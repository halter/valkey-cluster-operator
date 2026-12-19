package controller

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	cachev1alpha1 "github.com/halter/valkey-cluster-operator/api/v1alpha1"
	"github.com/valkey-io/valkey-go"
)

// Replication-tuning default bounds. Sizing rationale lives in the README's
// "Operator-managed defaults" table; values sized per the SP-1527 incident.
const (
	// managedDefaultReplBacklogMin is Valkey's compiled-in default (10mb).
	managedDefaultReplBacklogMin = int64(10 * 1024 * 1024)
	managedDefaultReplBacklogMax = int64(512 * 1024 * 1024)
	managedDefaultReplicaHardMax = int64(4 * 1024 * 1024 * 1024)
	// managedDefaultReplicaSoftSeconds is the soft-limit window (compiled
	// default is 60s).
	managedDefaultReplicaSoftSeconds = 120
	// valkeyCompiledSave is valkey's compiled-in save schedule
	// (initServerConfig in server.c, 9.0.2).
	valkeyCompiledSave = "3600 1 300 100 60 10000"
)

func managedDefaultParameters(valkeyCluster *cachev1alpha1.ValkeyCluster) []cachev1alpha1.ValkeyConfigParameter {
	return managedDefaultParametersForMemory(valkeyCluster, specMemoryLimitBytes(valkeyCluster))
}

// Only without rawConfig and on images parsing as valkey >= 8.0 — older
// servers refuse to boot on unknown file directives. Sized values keep
// hard <= memory/2 and backlog <= hard.
func managedDefaultParametersForMemory(valkeyCluster *cachev1alpha1.ValkeyCluster, memoryLimit int64) []cachev1alpha1.ValkeyConfigParameter {
	if valkeyCluster.Spec.ValkeyConfig != nil && valkeyCluster.Spec.ValkeyConfig.RawConfig != "" {
		return nil
	}
	if !imageSupportsManagedDefaults(valkeyCluster.Spec.Image) {
		return nil
	}

	defaults := []cachev1alpha1.ValkeyConfigParameter{
		{Name: "dual-channel-replication-enabled", Value: "yes"},
	}
	if save, ok := managedDefaultSave(valkeyCluster); ok {
		defaults = append(defaults, cachev1alpha1.ValkeyConfigParameter{Name: "save", Value: save})
	}

	if memoryLimit <= 0 {
		return defaults
	}

	hard := min(memoryLimit/2, managedDefaultReplicaHardMax)
	soft := hard / 2
	backlog := min(max(memoryLimit/16, managedDefaultReplBacklogMin), managedDefaultReplBacklogMax, hard)

	return append(defaults,
		cachev1alpha1.ValkeyConfigParameter{Name: "repl-backlog-size", Value: strconv.FormatInt(backlog, 10)},
		cachev1alpha1.ValkeyConfigParameter{Name: "client-output-buffer-limit", Value: fmt.Sprintf("replica %d %d %d", hard, soft, managedDefaultReplicaSoftSeconds)},
	)
}

// managedDefaultSave turns RDB snapshots off while the AOF is on: a pod
// restarts from its AOF and never reads a snapshot, so the schedule only adds
// forks. A spec that turns the AOF off gets valkey's compiled-in schedule back,
// stated explicitly so pods that had snapshots turned off converge to it live.
// Any spec save entry replaces the default wholesale.
func managedDefaultSave(valkeyCluster *cachev1alpha1.ValkeyCluster) (string, bool) {
	if valkeyCluster.Spec.ValkeyConfig == nil {
		return `""`, true
	}
	appendOnlyDisabled := false
	for _, p := range valkeyCluster.Spec.ValkeyConfig.Parameters {
		switch strings.ToLower(p.Name) {
		case "save":
			return "", false
		case "appendonly":
			appendOnlyDisabled = strings.EqualFold(strings.TrimSpace(liveConfigValue(p.Value)), "no")
		}
	}
	if appendOnlyDisabled {
		return valkeyCompiledSave, true
	}
	return `""`, true
}

// liveConfigValue returns the value CONFIG SET must send for a config-file
// value. The file parser reads a double-quoted token as its contents, but
// CONFIG SET takes its argument verbatim, so the file's `save ""` has to go
// out as an empty value: valkey rejects the two quote characters.
func liveConfigValue(value string) string {
	v := strings.TrimSpace(value)
	if len(v) < 2 || v[0] != '"' || v[len(v)-1] != '"' {
		return value
	}
	unquoted, err := strconv.Unquote(v)
	if err != nil {
		return value
	}
	return unquoted
}

// imageSupportsManagedDefaults reports whether the image tag positively
// parses as Valkey >= 8.0. Tags like "ghcr.io/halter/valkey-server:8.0.5",
// "ghcr.io/halter/valkey:8.0.2" and "...:8.1.9" qualify, and so does a tag
// pinned to a digest ("...:9.1.3@sha256:..."), whose tag still names the
// version. Anything that does not parse (no tag, a bare digest pin, non-numeric
// tags) is treated as unsupported so no directive lands in a config file that
// an unknown server version might refuse to boot with.
func imageSupportsManagedDefaults(image string) bool {
	if at := strings.Index(image, "@"); at >= 0 {
		image = image[:at]
	}
	idx := strings.LastIndex(image, ":")
	if idx < 0 || strings.Contains(image[idx:], "/") {
		return false
	}
	tag := strings.TrimPrefix(image[idx+1:], "v")
	parts := strings.SplitN(tag, ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	if _, err := strconv.Atoi(parts[1]); err != nil {
		return false
	}
	return major >= 8
}

func specMemoryLimitBytes(valkeyCluster *cachev1alpha1.ValkeyCluster) int64 {
	if valkeyCluster.Spec.Resources == nil {
		return 0
	}
	return valkeyCluster.Spec.Resources.Limits.Memory().Value()
}

func podMemoryLimitBytes(valkeyCluster *cachev1alpha1.ValkeyCluster, pod *corev1.Pod) int64 {
	for _, container := range pod.Spec.Containers {
		if container.Name != "valkey-cluster-node" {
			continue
		}
		if v := container.Resources.Limits.Memory().Value(); v > 0 {
			return v
		}
	}
	return specMemoryLimitBytes(valkeyCluster)
}

// managedConfigEntries returns the ordered list of config directives the
// operator actively manages on running pods: the operator-wide defaults
// followed by the spec's valkeyConfig.parameters. For directives where the
// same name appears more than once (e.g. client-output-buffer-limit once per
// client class), later entries win for the class/value they address,
// matching valkey.conf semantics — so spec parameters override the defaults.
// getValkeyConfigContent renders these entries in this order into the config
// file (where the server applies last-line-wins at boot), and
// reconcileValkeyConfig live-applies their effectiveManagedConfig collapse,
// keeping the live-applied state and the restart state identical.
func managedConfigEntries(valkeyCluster *cachev1alpha1.ValkeyCluster) []cachev1alpha1.ValkeyConfigParameter {
	return appendSpecParameters(valkeyCluster, managedDefaultParameters(valkeyCluster))
}

// managedConfigEntriesForPod sizes the defaults from the pod's actual
// container memory limit, which can lag spec.resources until the pod is
// replaced by the rolling update.
func managedConfigEntriesForPod(valkeyCluster *cachev1alpha1.ValkeyCluster, pod *corev1.Pod) []cachev1alpha1.ValkeyConfigParameter {
	return appendSpecParameters(valkeyCluster,
		managedDefaultParametersForMemory(valkeyCluster, podMemoryLimitBytes(valkeyCluster, pod)))
}

func appendSpecParameters(valkeyCluster *cachev1alpha1.ValkeyCluster, entries []cachev1alpha1.ValkeyConfigParameter) []cachev1alpha1.ValkeyConfigParameter {
	if valkeyCluster.Spec.ValkeyConfig != nil {
		entries = append(entries, valkeyCluster.Spec.ValkeyConfig.Parameters...)
	}
	return entries
}

// effectiveManagedConfig collapses the ordered managed entries into a single
// effective desired value per directive, later entries overriding earlier
// ones — the state a pod restart would produce from the rendered config file
// (last line wins in valkey.conf). The live-apply path must work on this
// collapsed form: each raw entry is compared against a config snapshot taken
// once per pod, so applying the raw list would flip a directive that appears
// in both the defaults and the spec (e.g. an overridden repl-backlog-size)
// between the two values on alternating reconciles, never settling.
//
// client-output-buffer-limit is merged per client class rather than replaced
// wholesale, mirroring how one config-file line per class composes.
func effectiveManagedConfig(entries []cachev1alpha1.ValkeyConfigParameter) []cachev1alpha1.ValkeyConfigParameter {
	effective := make([]cachev1alpha1.ValkeyConfigParameter, 0, len(entries))
	index := make(map[string]int, len(entries))
	for _, e := range entries {
		i, seen := index[e.Name]
		if !seen {
			index[e.Name] = len(effective)
			effective = append(effective, e)
			continue
		}
		if e.Name == "client-output-buffer-limit" {
			effective[i].Value = mergeClientOutputBufferLimit(effective[i].Value, e.Value)
			continue
		}
		if e.Name == "save" {
			effective[i].Value = mergeSave(effective[i].Value, e.Value)
			continue
		}
		effective[i].Value = e.Value
	}
	return effective
}

// mergeSave composes save lines the way the config file does: each line adds
// its points to the schedule, and an empty one clears it
// (setConfigSaveOption in config.c, 9.0.2).
func mergeSave(base, next string) string {
	if strings.TrimSpace(liveConfigValue(next)) == "" || strings.TrimSpace(liveConfigValue(base)) == "" {
		return next
	}
	return base + " " + next
}

// mergeClientOutputBufferLimit overlays the classes present in the override
// value onto the base value, keeping base classes the override does not
// mention. If either value does not parse as "class hard soft seconds"
// groups the override wins wholesale — the server will reject it and the
// error surfaces through the rejected-directive path.
func mergeClientOutputBufferLimit(base, override string) string {
	baseFields := strings.Fields(base)
	overrideFields := strings.Fields(override)
	if len(overrideFields) == 0 || len(overrideFields)%4 != 0 || len(baseFields)%4 != 0 {
		return override
	}
	var classOrder []string
	classes := map[string][]string{}
	for _, fields := range [][]string{baseFields, overrideFields} {
		for i := 0; i+3 < len(fields); i += 4 {
			class := strings.ToLower(fields[i])
			if class == "slave" {
				class = "replica"
			}
			if _, ok := classes[class]; !ok {
				classOrder = append(classOrder, class)
			}
			classes[class] = fields[i+1 : i+4]
		}
	}
	parts := make([]string, 0, len(classOrder))
	for _, class := range classOrder {
		parts = append(parts, class+" "+strings.Join(classes[class], " "))
	}
	return strings.Join(parts, " ")
}

// reconcileValkeyConfig live-applies the managed config directives to every
// running pod via CONFIG GET -> compare -> CONFIG SET, generalising the
// reconcileAuth pattern. The config file (ConfigMap) only takes effect on pod
// restart — and the ConfigMap is mounted via subPath, so running pods never
// even see file updates. Without the live apply, a spec.valkeyConfig change
// goes nowhere until pods happen to restart, and manual CONFIG SET drift
// (e.g. incident remediation) silently reverts on any restart with nothing
// converging it back. Running this every reconcile gives both directions:
// declarative changes reach running pods without restarts, and runtime drift
// on managed directives converges back to spec.
//
// Directives that the server rejects at runtime (immutable configs) are
// collected per pod and returned so the caller can drive a health-gated
// rolling restart; pods restart onto the already-updated config file.
// Directives unknown to the running server version are skipped with a warning
// — a restart would not help and the unknown directive in the config file
// would prevent the pod from booting at all.
func (r *ValkeyClusterReconciler) reconcileValkeyConfig(ctx context.Context, valkeyCluster *cachev1alpha1.ValkeyCluster) ([]corev1.Pod, error) {
	logger := log.FromContext(ctx)

	if len(effectiveManagedConfig(managedConfigEntries(valkeyCluster))) == 0 {
		return nil, nil
	}

	podList := &corev1.PodList{}
	listOpts := []client.ListOption{
		client.InNamespace(valkeyCluster.Namespace),
		client.MatchingLabels(labelsForValkeyCluster(valkeyCluster.Name)),
	}
	if err := r.List(ctx, podList, listOpts...); err != nil {
		return nil, err
	}

	// Everything evented here — successful applies included — is aggregated
	// and evented once per directive per reconcile rather than once per pod:
	// client-go's event spam filter budgets by involved object (burst of 25,
	// refilling one per 5 minutes), so per-pod repeats (e.g. a fleet-defaults
	// rollout touching every pod of a large cluster in one reconcile) would
	// starve the cluster's whole event stream.
	appliedDirectives := map[string]int{}
	unknownDirectives := map[string]int{}
	rejectedDirectives := map[string]string{}
	restartDirectives := map[string]string{}

	var podsNeedingRestart []corev1.Pod
	for _, pod := range podList.Items {
		if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || pod.Status.PodIP == "" {
			continue
		}
		entries := effectiveManagedConfig(managedConfigEntriesForPod(valkeyCluster, &pod))
		if len(entries) == 0 {
			continue
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name)
		}
		valkeyClient, err := r.NewValkeyClient(ctx, valkeyCluster, pod.Status.PodIP, VALKEY_PORT)
		if err != nil {
			return nil, fmt.Errorf("failed to create valkey client for pod %s: %w", pod.Name, err)
		}
		defer valkeyClient.Close()

		current, err := valkeyClient.Do(ctx, valkeyClient.B().ConfigGet().Parameter(names...).Build()).AsStrMap()
		if err != nil {
			return nil, fmt.Errorf("failed to get config from pod %s: %w", pod.Name, err)
		}

		needsRestart := false
		for _, e := range entries {
			currentValue, known := current[e.Name]
			if !known {
				// CONFIG GET omits directives this server version does not
				// recognise. Don't restart for it: the directive is also in
				// the config file, and an unknown file directive would stop
				// the recreated pod from booting.
				unknownDirectives[e.Name]++
				continue
			}
			value := liveConfigValue(e.Value)
			if valkeyConfigValueEqual(e.Name, value, currentValue) {
				continue
			}
			err := valkeyClient.Do(ctx, valkeyClient.B().ConfigSet().
				ParameterValue().
				ParameterValue(e.Name, value).
				Build()).Error()
			if err == nil {
				logger.Info("Applied config directive to running pod",
					"pod", pod.Name, "directive", e.Name, "value", e.Value)
				appliedDirectives[e.Name]++
				continue
			}
			if _, isServerErr := valkey.IsValkeyErr(err); isServerErr {
				if isConfigSetRestartableError(err) {
					restartDirectives[e.Name] = err.Error()
					needsRestart = true
				} else {
					rejectedDirectives[e.Name] = err.Error()
				}
				continue
			}
			return nil, fmt.Errorf("failed to set config %s on pod %s: %w", e.Name, pod.Name, err)
		}
		if needsRestart {
			podsNeedingRestart = append(podsNeedingRestart, pod)
		}
	}

	for name, count := range appliedDirectives {
		r.Recorder.Event(valkeyCluster, "Normal", "ConfigUpdated",
			fmt.Sprintf("Applied %s to %d pod(s)", name, count))
	}
	for name, count := range unknownDirectives {
		logger.Info("Skipping config directive unknown to running server",
			"directive", name, "pods", count)
		r.Recorder.Event(valkeyCluster, "Warning", "ConfigDirectiveUnknown",
			fmt.Sprintf("Directive %q is not recognised by the valkey server (%d pods); skipping live apply", name, count))
	}
	for name, errText := range rejectedDirectives {
		logger.Info("Config directive rejected by server, not restarting",
			"directive", name, "error", errText)
		r.Recorder.Event(valkeyCluster, "Warning", "ConfigValueRejected",
			fmt.Sprintf("CONFIG SET %s rejected (%s); fix the value in spec.valkeyConfig — pods restarted with this value in the config file may fail to boot", name, errText))
	}
	for name, errText := range restartDirectives {
		logger.Info("Config directive not settable at runtime, scheduling rolling restart",
			"directive", name, "error", errText, "pods", len(podsNeedingRestart))
		r.Recorder.Event(valkeyCluster, "Warning", "ConfigRequiresRestart",
			fmt.Sprintf("%s cannot be set at runtime (%s); applying via health-gated rolling restart of %d pods", name, errText, len(podsNeedingRestart)))
	}

	return podsNeedingRestart, nil
}

// isConfigSetRestartableError reports whether a CONFIG SET server rejection
// means the directive can only be applied by restarting the pod onto the
// updated config file. Valkey formats these rejections as "... can't set
// immutable config" and "... can't set protected config" — both file-settable
// classes (the errstr ternary in configSetCommand,
// https://github.com/valkey-io/valkey/blob/8.0.5/src/config.c).
// Every other rejection is treated as a value error, for which the caller
// must NOT restart: the same value sits in the rendered config file, and
// valkey 8.0.5 refuses to boot on an invalid file directive (verified against
// ghcr.io/halter/valkey-server:8.0.5), so restarting would trade a
// running-but-stale pod for a crash-looping one.
func isConfigSetRestartableError(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "can't set immutable config") ||
		strings.Contains(msg, "can't set protected config")
}

// valkeyConfigValueEqual reports whether a desired config value and the value
// CONFIG GET returned are semantically equal. CONFIG GET canonicalises values
// (memory sizes come back as plain byte counts, client-output-buffer-limit
// comes back as the full three-class string), so a plain string compare would
// report perpetual mismatches and re-SET on every reconcile.
func valkeyConfigValueEqual(name, desired, current string) bool {
	d := strings.TrimSpace(desired)
	c := strings.TrimSpace(current)
	if strings.EqualFold(d, c) {
		return true
	}
	if name == "client-output-buffer-limit" {
		return clientOutputBufferLimitSatisfied(d, c)
	}
	if name == "save" {
		return strings.Join(strings.Fields(d), " ") == strings.Join(strings.Fields(c), " ")
	}
	if dv, ok := parseValkeyMemory(d); ok {
		if cv, ok := parseValkeyMemory(c); ok {
			return dv == cv
		}
	}
	return false
}

// parseValkeyMemory parses a value in valkey.conf memory notation into bytes.
// Units per the "Note on units" header of
// https://github.com/valkey-io/valkey/blob/8.0.5/valkey.conf:
// 1k => 1000, 1kb => 1024, 1m => 1000*1000, 1mb => 1024*1024,
// 1g => 1000*1000*1000, 1gb => 1024*1024*1024, case insensitive.
// Round-trip verified against ghcr.io/halter/valkey-server:8.0.5:
// CONFIG SET repl-backlog-size 512mb -> CONFIG GET returns "536870912".
func parseValkeyMemory(s string) (int64, bool) {
	s = strings.ToLower(strings.TrimSpace(s))
	mult := int64(1)
	switch {
	case strings.HasSuffix(s, "kb"):
		mult, s = 1024, strings.TrimSuffix(s, "kb")
	case strings.HasSuffix(s, "mb"):
		mult, s = 1024*1024, strings.TrimSuffix(s, "mb")
	case strings.HasSuffix(s, "gb"):
		mult, s = 1024*1024*1024, strings.TrimSuffix(s, "gb")
	case strings.HasSuffix(s, "k"):
		mult, s = 1000, strings.TrimSuffix(s, "k")
	case strings.HasSuffix(s, "m"):
		mult, s = 1000*1000, strings.TrimSuffix(s, "m")
	case strings.HasSuffix(s, "g"):
		mult, s = 1000*1000*1000, strings.TrimSuffix(s, "g")
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0, false
	}
	return n * mult, true
}

type clientOutputBufferLimit struct {
	hard, soft, seconds int64
}

// parseClientOutputBufferLimitClasses parses "class hard soft seconds"
// groups. Class names are normalised so "slave" and "replica" compare equal
// (CONFIG GET reports the class as "slave" for compatibility; config files
// may use either spelling).
func parseClientOutputBufferLimitClasses(s string) (map[string]clientOutputBufferLimit, bool) {
	fields := strings.Fields(s)
	if len(fields) == 0 || len(fields)%4 != 0 {
		return nil, false
	}
	out := make(map[string]clientOutputBufferLimit, len(fields)/4)
	for i := 0; i < len(fields); i += 4 {
		class := strings.ToLower(fields[i])
		if class == "slave" {
			class = "replica"
		}
		hard, ok := parseValkeyMemory(fields[i+1])
		if !ok {
			return nil, false
		}
		soft, ok := parseValkeyMemory(fields[i+2])
		if !ok {
			return nil, false
		}
		seconds, err := strconv.ParseInt(fields[i+3], 10, 64)
		if err != nil {
			return nil, false
		}
		out[class] = clientOutputBufferLimit{hard: hard, soft: soft, seconds: seconds}
	}
	return out, true
}

// clientOutputBufferLimitSatisfied reports whether every class present in the
// desired value matches the corresponding class in the current (canonical,
// all-classes) value. Classes not mentioned in the desired value are left to
// their current setting, mirroring how a config-file line for one class does
// not affect the others.
func clientOutputBufferLimitSatisfied(desired, current string) bool {
	des, ok := parseClientOutputBufferLimitClasses(desired)
	if !ok {
		return false
	}
	cur, ok := parseClientOutputBufferLimitClasses(current)
	if !ok {
		return false
	}
	for class, want := range des {
		got, present := cur[class]
		if !present || got != want {
			return false
		}
	}
	return true
}

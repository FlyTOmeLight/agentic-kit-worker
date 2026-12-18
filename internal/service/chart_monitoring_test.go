package service

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkerChartMonitoringTemplates(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm not installed; skipping chart template verification")
	}
	chartDir := filepath.Join("..", "..", "charts", "agentic-kit-worker")

	// 1. Default values emit zero monitoring resources or env overrides.
	defaultOut, err := runWorkerHelmTemplate("demo", chartDir, "--set", "existingSecret=worker-sec")
	if err != nil {
		t.Fatalf("default helm template failed: %v\n%s", err, defaultOut)
	}
	for _, required := range []string{
		`SamePrefixEnabled = "${env:COMPACTION_SAME_PREFIX_ENABLED:false}"`,
		`SamePrefixToolChoice = "${env:COMPACTION_SAME_PREFIX_TOOL_CHOICE:}"`,
	} {
		if !strings.Contains(defaultOut, required) {
			t.Fatalf("default chart missing %q", required)
		}
	}
	for _, forbidden := range []string{
		"kind: ServiceMonitor",
		"demo-worker-metrics",
		"name: METRICS_ENABLE",
		"name: ADMIN_LISTEN_ADDR",
	} {
		if strings.Contains(defaultOut, forbidden) {
			t.Fatalf("default chart unexpectedly rendered %q", forbidden)
		}
	}

	// 2. Legacy upgrade (--reuse-values where metrics block is absent) must render cleanly.
	legacyOut, err := runWorkerHelmTemplate("demo", chartDir,
		"--set", "existingSecret=worker-sec",
		"--set", "metrics=null",
	)
	if err != nil {
		t.Fatalf("legacy reuse-values render failed: %v\n%s", err, legacyOut)
	}
	if strings.Contains(legacyOut, "kind: ServiceMonitor") || strings.Contains(legacyOut, "demo-worker-metrics") {
		t.Fatalf("legacy render unexpectedly created monitoring resources:\n%s", legacyOut)
	}

	// 3. Full monitoring enabled: structurally verify Service <-> ServiceMonitor labels and port names.
	monOut, err := runWorkerHelmTemplate("demo", chartDir,
		"--set", "existingSecret=worker-sec",
		"--set", "metrics.enabled=true",
		"--set", "metrics.adminListen=:9091",
		"--set", "metrics.serviceMonitor.enabled=true",
	)
	if err != nil {
		t.Fatalf("monitoring helm template failed: %v\n%s", err, monOut)
	}
	docs := strings.Split(monOut, "\n---")
	deployDoc := findWorkerYAMLDoc(docs, "Deployment", "demo-worker")
	if deployDoc == "" ||
		!hasWorkerNamedContainerPort(deployDoc, "metrics", "9091") ||
		!strings.Contains(deployDoc, "name: METRICS_ENABLE") ||
		!strings.Contains(deployDoc, `value: "true"`) ||
		!strings.Contains(deployDoc, "name: ADMIN_LISTEN_ADDR") ||
		!strings.Contains(deployDoc, `value: ":9091"`) {
		t.Fatalf("Deployment missing expected metrics port/env:\n%s", deployDoc)
	}
	svcDoc := findWorkerYAMLDoc(docs, "Service", "demo-worker-metrics")
	if svcDoc == "" ||
		!strings.Contains(svcDoc, "app: demo-worker-metrics") ||
		!strings.Contains(svcDoc, "- name: metrics") ||
		!strings.Contains(svcDoc, "port: 9091") ||
		!strings.Contains(svcDoc, "targetPort: metrics") {
		t.Fatalf("metrics Service invalid:\n%s", svcDoc)
	}
	smDoc := findWorkerYAMLDoc(docs, "ServiceMonitor", "demo-worker")
	if smDoc == "" ||
		!strings.Contains(smDoc, "app: demo-worker-metrics") ||
		!strings.Contains(smDoc, "- port: metrics") ||
		!strings.Contains(smDoc, "path: /metrics") {
		t.Fatalf("ServiceMonitor does not match metrics Service:\n%s", smDoc)
	}

	// 4. Without adminListen, metrics Service falls back to health port (8081).
	fallbackOut, err := runWorkerHelmTemplate("demo", chartDir,
		"--set", "existingSecret=worker-sec",
		"--set", "metrics.enabled=true",
		"--set", "metrics.service.enabled=true",
	)
	if err != nil {
		t.Fatalf("fallback helm template failed: %v\n%s", err, fallbackOut)
	}
	if svc := findWorkerYAMLDoc(
		strings.Split(fallbackOut, "\n---"),
		"Service",
		"demo-worker-metrics",
	); !strings.Contains(
		svc,
		"targetPort: health",
	) {
		t.Fatalf("expected targetPort: health when adminListen is empty:\n%s", svc)
	}

	// 5. Existing-Secret admin port migration via explicit numeric targetPort.
	tpOut, err := runWorkerHelmTemplate("demo", chartDir,
		"--set", "existingSecret=worker-sec",
		"--set", "metrics.serviceMonitor.enabled=true",
		"--set", "metrics.service.targetPort=9091",
	)
	if err != nil {
		t.Fatalf("explicit targetPort migration failed: %v\n%s", err, tpOut)
	}
	if svc := findWorkerYAMLDoc(
		strings.Split(tpOut, "\n---"),
		"Service",
		"demo-worker-metrics",
	); !strings.Contains(
		svc,
		"targetPort: 9091",
	) {
		t.Fatalf("expected targetPort: 9091:\n%s", svc)
	}

	// 6. Long 53-char Helm release names sharing a 51-char prefix must produce distinct <= 63-char names.
	longA := strings.Repeat("w", 51) + "qa"
	longB := strings.Repeat("w", 51) + "qb"
	longOutA, err := runWorkerHelmTemplate(longA, chartDir,
		"--set", "existingSecret=worker-sec",
		"--set", "metrics.enabled=true",
		"--set", "metrics.adminListen=:9091",
		"--set", "metrics.serviceMonitor.enabled=true",
	)
	if err != nil {
		t.Fatalf("53-char release A render failed: %v\n%s", err, longOutA)
	}
	longOutB, err := runWorkerHelmTemplate(longB, chartDir,
		"--set", "existingSecret=worker-sec",
		"--set", "metrics.enabled=true",
		"--set", "metrics.adminListen=:9091",
		"--set", "metrics.serviceMonitor.enabled=true",
	)
	if err != nil {
		t.Fatalf("53-char release B render failed: %v\n%s", err, longOutB)
	}
	svcNameA := findWorkerMetricsServiceName(longOutA)
	svcNameB := findWorkerMetricsServiceName(longOutB)
	if svcNameA == "" || svcNameB == "" || svcNameA == svcNameB {
		t.Fatalf("long release metrics Service names collided or missing: A=%q B=%q", svcNameA, svcNameB)
	}
	for _, longOut := range []string{longOutA, longOutB} {
		for _, doc := range strings.Split(longOut, "\n---") {
			if !strings.Contains(doc, "kind: Service\n") &&
				!strings.Contains(doc, "kind: ServiceMonitor\n") {
				continue
			}
			for _, line := range strings.Split(doc, "\n") {
				trimmed := strings.TrimSpace(line)
				for _, prefix := range []string{"name: ", "app: "} {
					if after, ok := strings.CutPrefix(
						trimmed,
						prefix,
					); ok &&
						strings.Contains(after, "www") {
						val := strings.Trim(after, `"'`)
						if len(val) > 63 || strings.HasSuffix(val, "-") {
							t.Fatalf(
								"K8s name/label exceeds 63 chars or has trailing dash: %q (len=%d)",
								val,
								len(val),
							)
						}
					}
				}
			}
		}
	}

	// 7. Fail-fast guards: port 8081 collision, loopback range, expanded IPv6 loopback, malformed IPv6, leading zeros, disabled metrics.
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{
			name: "adminListen collides with health port 8081",
			args: []string{"--set", "metrics.service.enabled=true", "--set", "metrics.adminListen=:8081"},
			want: "8081",
		},
		{
			name: "loopback 127.0.0.1",
			args: []string{"--set", "metrics.service.enabled=true", "--set", "metrics.adminListen=127.0.0.1:9091"},
			want: "binds loopback",
		},
		{
			name: "loopback 127.0.0.2",
			args: []string{"--set", "metrics.service.enabled=true", "--set", "metrics.adminListen=127.0.0.2:9091"},
			want: "binds loopback",
		},
		{
			name: "expanded IPv6 loopback",
			args: []string{"--set", "metrics.service.enabled=true", "--set", "metrics.adminListen=[0:0:0:0:0:0:0:1]:9091"},
			want: "binds loopback",
		},
		{
			name: "hex IPv4-mapped IPv6 loopback",
			args: []string{"--set", "metrics.service.enabled=true", "--set", "metrics.adminListen=[::ffff:7f00:1]:9091"},
			want: "binds loopback",
		},
		{
			name: "expanded IPv4-mapped IPv6 loopback",
			args: []string{"--set", "metrics.service.enabled=true", "--set", "metrics.adminListen=[0:0:0:0:0:ffff:7f00:1]:9091"},
			want: "binds loopback",
		},
		{
			name: "zero-padded IPv4-mapped IPv6 loopback",
			args: []string{"--set", "metrics.service.enabled=true", "--set", "metrics.adminListen=[::0:ffff:7f00:1]:9091"},
			want: "binds loopback",
		},
		{
			name: "unbracketed IPv6",
			args: []string{"--set", "metrics.service.enabled=true", "--set", "metrics.adminListen=::9091"},
			want: "valid host:port",
		},
		{
			name: "leading zero octal port 01000",
			args: []string{"--set", "metrics.service.enabled=true", "--set", "metrics.adminListen=:01000"},
			want: "without leading zeros",
		},
		{
			name: "leading zero port 09091",
			args: []string{"--set", "metrics.service.enabled=true", "--set", "metrics.adminListen=:09091"},
			want: "without leading zeros",
		},
		{
			name: "metrics disabled with serviceMonitor",
			args: []string{"--set", "metrics.enabled=false", "--set", "metrics.adminListen=:9091", "--set", "metrics.serviceMonitor.enabled=true"},
			want: "must not be false",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"--set", "existingSecret=worker-sec"}, tc.args...)
			out, err := runWorkerHelmTemplate("demo", chartDir, args...)
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("expected failure containing %q, err=%v out=%s", tc.want, err, out)
			}
		})
	}
}

func findWorkerYAMLDoc(docs []string, kind, name string) string {
	wantKind := "kind: " + kind
	wantName := "name: " + name
	for _, d := range docs {
		hasKind, hasName := false, false
		for _, line := range strings.Split(d, "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == wantKind {
				hasKind = true
			}
			if trimmed == wantName {
				hasName = true
			}
		}
		if hasKind && hasName {
			return d
		}
	}
	return ""
}

func hasWorkerNamedContainerPort(deployDoc, portName, portNumber string) bool {
	lines := strings.Split(deployDoc, "\n")
	wantName := "- name: " + portName
	wantPort := "containerPort: " + portNumber
	for i := 0; i < len(lines)-1; i++ {
		if strings.TrimSpace(lines[i]) == wantName && strings.TrimSpace(lines[i+1]) == wantPort {
			return true
		}
	}
	return false
}

func findWorkerMetricsServiceName(rendered string) string {
	for _, doc := range strings.Split(rendered, "\n---") {
		if !strings.Contains(doc, "kind: Service\n") ||
			!strings.Contains(doc, "app.kubernetes.io/component: worker-metrics") {
			continue
		}
		for _, line := range strings.Split(doc, "\n") {
			if after, ok := strings.CutPrefix(strings.TrimSpace(line), "name: "); ok {
				return strings.Trim(after, `"'`)
			}
		}
	}
	return ""
}

func runWorkerHelmTemplate(release, chartDir string, extraArgs ...string) (string, error) {
	args := append([]string{"template", release, chartDir}, extraArgs...)
	out, err := exec.Command("helm", args...).CombinedOutput()
	return string(out), err
}

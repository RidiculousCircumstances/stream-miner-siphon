package console

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"charm.land/lipgloss/v2"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/layout"
)

var actionNames = map[Action]string{
	Inspect: "Inspect installed service", Setup: "Connect and enroll node", Save: "Edit output settings",
	Check: "Check connection", Test: "Test local delivery", Logs: "Read service journal", Report: "Save diagnostic report",
	Install: "Install service", Start: "Start service", Stop: "Stop service", Restart: "Restart service",
	Enable: "Enable autostart", Disable: "Disable autostart", Remove: "Remove service",
	FindUpdate: "Verify update artifact", Update: "Apply update", Recover: "Recover interrupted update", Manual: "Run manually",
}

func (m *model) actions() []Action {
	switch m.tab {
	case overview:
		if m.snapshot.Service.Installed || m.snapshot.RetainedConfig {
			return []Action{Inspect}
		}
		return []Action{Setup}
	case settings:
		if (m.snapshot.Service.Installed && m.snapshot.Managed == nil) || m.snapshot.RetainedConfig {
			return []Action{Inspect}
		}
		return []Action{Save, Check}
	case diagnostics:
		if m.snapshot.Service.Installed {
			return []Action{Check, Test, Logs, Report}
		}
		return []Action{Check, Test, Report}
	case maintenance:
		if m.snapshot.UpdateRunning {
			return []Action{Inspect}
		}
		if !m.snapshot.Service.Installed {
			if m.snapshot.Service.Available {
				return []Action{Install, Manual, FindUpdate}
			}
			return []Action{Manual, FindUpdate}
		}
		if m.snapshot.NextUpdateRecovery {
			return []Action{Recover}
		}
		return []Action{Start, Stop, Restart, Enable, Disable, FindUpdate, Remove}
	}
	return nil
}

func (m *model) current() config.LocalPaths {
	if m.snapshot.Managed != nil {
		return *m.snapshot.Managed
	}
	return m.snapshot.Workspace
}

func (m *model) body() string {
	var lines []string
	f := func(key, value string) { lines = append(lines, m.text(key)+"  "+safe(value)) }
	switch m.tab {
	case overview:
		service := m.snapshot.Service
		switch {
		case !service.Available:
			f("Service", m.text("systemd unavailable"))
		case !service.Installed:
			f("Service", m.text("Not installed"))
			if m.snapshot.RetainedConfig {
				lines = append(lines, m.text("Service configuration retained"))
			}
		default:
			f("Service", m.text(service.Active)+" / "+m.text(service.Sub))
			f("Autostart", m.text(service.Autostart))
		}
		f("Platform", m.current().ControlPlaneURL)
		if m.snapshot.Registered {
			f("Node", m.snapshot.Node)
			f("Delivery route", m.snapshot.Feed+" → "+m.snapshot.Destination)
			f("Managed by Platform", fmt.Sprint(m.snapshot.SavedConfigVersion))
		} else {
			lines = append(lines, m.text("No readable node registration"))
		}
		if status := m.snapshot.Runtime; status != nil {
			f("Observed at", status.UpdatedAt.Local().Format("15:04:05"))
			f("Platform connection", m.text(status.Connection))
			f("Applied configuration", fmt.Sprintf("%s · %d", status.Sink, status.ConfigVersion))
			count := 0
			for _, entry := range status.Deliveries {
				if entry.State == "downloading" {
					count++
				}
			}
			f("Downloading", fmt.Sprint(count))
			if !status.LastAccepted.IsZero() {
				f("Last sink acceptance", status.LastAccepted.Local().Format("02 Jan 15:04:05"))
			}
		}
	case settings:
		p := m.current()
		f("Saved locally", p.FileDir)
		f("Path template", m.layoutName(p))
		f("On conflict", m.text(p.Layout.Conflict))
		f("Output access", m.text(p.Layout.Access))
		if preview, err := m.preview(p); err == nil {
			f("Preview", preview)
		}
		if m.diagnostic != nil {
			if check := m.diagnostic.Health.Checks["file_sink"]; check != "" {
				f("Directory access", m.text(string(check)))
			}
		}
		if rt := m.snapshot.Runtime; rt != nil {
			f("Applied configuration", rt.Applied.FileDir+" · "+m.layoutName(rt.Applied))
		}
		lines = append(lines, m.text("Sink mode and polling policy are managed by Platform."))
	case deliveries:
		rt := m.snapshot.Runtime
		if m.snapshot.Service.Installed && m.snapshot.Service.Active != "active" {
			lines = append(lines, m.text("Service stopped"))
		}
		if rt == nil {
			lines = append(lines, m.text("No observed deliveries"))
		} else if len(rt.Deliveries) == 0 {
			lines = append(lines, m.text("No new results"))
		} else {
			f("Observed at", rt.UpdatedAt.Local().Format("15:04:05"))
			for _, event := range rt.Deliveries {
				f(event.Time.Local().Format("15:04:05"), fmt.Sprintf("#%d  %s  %d B  %s", event.ID, event.Dataset, event.Size, m.text(event.State)))
				if event.Path != "" {
					lines = append(lines, "  "+safe(event.Path))
				}
				if event.Reason != "" {
					lines = append(lines, "  "+safe(m.text(event.Reason)))
				}
			}
		}
		lines = append(lines, m.text("ACK confirms acceptance by Siphon. Consumer processing has its own status."))
	case diagnostics:
		if m.diagnostic != nil {
			if m.diagnostic.Problem != "" {
				lines = append(lines, m.text(m.diagnostic.Problem))
			}
			keys := make([]string, 0, len(m.diagnostic.Health.Checks))
			for key := range m.diagnostic.Health.Checks {
				keys = append(keys, key)
			}
			slices.Sort(keys)
			for _, key := range keys {
				f(key, string(m.diagnostic.Health.Checks[key]))
			}
			if m.diagnostic.FreeBytes != nil {
				f("Free output space", fmt.Sprintf("%.1f MiB", float64(*m.diagnostic.FreeBytes)/(1<<20)))
			}
		}
	case maintenance:
		if m.snapshot.LastUpdate != "" {
			f("Last update", m.text(m.snapshot.LastUpdate))
			if m.snapshot.UpdatePhase != "" {
				f("Update phase", m.text(m.snapshot.UpdatePhase))
			}
		}
		if !m.snapshot.Service.Available {
			lines = append(lines, m.text("systemd is unavailable. Manual run is available."))
		}
		if m.snapshot.NextUpdateRecovery {
			lines = append(lines, m.text("The previous update needs recovery."))
		}
	}
	if actions := m.actions(); len(actions) > 0 {
		if len(lines) > 0 {
			lines = append(lines, "")
		}
		for index, action := range actions {
			label := m.text(actionNames[action])
			if index == m.index {
				label = lipgloss.NewStyle().Foreground(lipgloss.Color("6")).Bold(true).Render("› " + label)
			} else {
				label = "  " + label
			}
			lines = append(lines, label)
		}
	}
	if m.result != "" {
		result := m.result
		if m.busy {
			result = fmt.Sprintf("%s  %s", result, time.Since(m.started).Truncate(time.Second))
		}
		lines = append([]string{result, ""}, lines...)
	}
	return strings.Join(lines, "\n")
}

func (m *model) layoutName(p config.LocalPaths) string {
	if p.Layout.Template == "" {
		return m.text("Legacy path")
	}
	return p.Layout.Template
}

func (m *model) preview(p config.LocalPaths) (string, error) {
	if !p.Layout.Configured() {
		return p.FileDir + "/<installation>/<feed>/source-avito/<delivery>-8499450280", nil
	}
	source := "avito"
	parts, err := p.Layout.Resolve(p.FileDir, &source, "8499450280")
	if err != nil {
		return "", err
	}
	return strings.Join(append([]string{strings.TrimSuffix(p.FileDir, "/")}, parts...), "/"), nil
}

func withDefaults(p config.LocalPaths) config.LocalPaths {
	if p.Layout.Conflict == "" {
		p.Layout.Conflict = layout.Reject
	}
	if p.Layout.Access == "" {
		p.Layout.Access = layout.Private
	}
	return p
}

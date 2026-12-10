package console

import (
	"fmt"
	"path/filepath"

	"charm.land/bubbles/v2/key"
	tea "charm.land/bubbletea/v2"
	"charm.land/huh/v2"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/install"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/layout"
)

func (m *model) open(action Action) tea.Cmd {
	m.result = ""
	m.draft = Request{Action: action, Paths: withDefaults(m.current())}
	switch action {
	case Setup:
		if m.snapshot.Registered {
			m.tab = settings
			m.index = 0
			m.refresh()
			return nil
		}
		return m.fields(m.text("Connect and enroll node"), append([]huh.Field{
			huh.NewInput().Title(m.text("Platform URL")).Value(&m.draft.Paths.ControlPlaneURL),
			huh.NewInput().Title(m.text("One-time enrollment token")).EchoMode(huh.EchoModePassword).Value(&m.draft.Token),
		}, m.settingFields()...)...)
	case Save:
		return m.fields(m.text("Edit output settings"), m.settingFields()...)
	case Install:
		if m.snapshot.RetainedConfig && m.snapshot.Managed == nil {
			return m.dispatch(Request{Action: Inspect})
		}
		if !m.snapshot.Registered {
			m.result = m.text("Enroll this workspace first")
			m.refresh()
			return nil
		}
		m.draft.Autostart = true
		return m.fields(m.text("Install service"),
			huh.NewConfirm().Title(m.text("Enable autostart")).Value(&m.draft.Autostart).Affirmative(m.text("Yes")).Negative(m.text("No")),
		)
	case Report:
		m.draft.ReportPath = filepath.Join(filepath.Dir(m.snapshot.Workspace.StatePath), "siphon-diagnostics.json")
		return m.fields(m.text("Save diagnostic report"),
			huh.NewInput().Title(m.text("New report path")).Value(&m.draft.ReportPath))
	case FindUpdate:
		return m.fields(m.text("Verify update artifact"),
			huh.NewInput().Title(m.text("HTTPS artifact URL or local file")).Value(&m.draft.Artifact),
			huh.NewInput().Title(m.text("Trusted SHA-256 checksum")).Value(&m.draft.Digest))
	case Test:
		return m.review(m.draft, m.text("Run an isolated test on the output filesystem. No working deliveries are claimed."))
	case Start, Stop, Restart, Enable, Disable, Remove, Recover:
		body := m.text(actionNames[action]) + " · " + install.ServiceName
		if action == Remove {
			body += "\n" + m.text("Keep configuration, enrollment, delivery journal and results.")
		}
		return m.review(m.draft, body)
	default:
		return m.dispatch(m.draft)
	}
}

func (m *model) settingFields() []huh.Field {
	return []huh.Field{
		huh.NewInput().Title(m.text("Output directory")).Value(&m.draft.Paths.FileDir),
		huh.NewInput().Title(m.text("Relative directory template")).Description(m.text("Empty uses the legacy path. {source_key} and {dataset_name} come from the Dataset.")).Value(&m.draft.Paths.Layout.Template),
		huh.NewSelect[string]().Title(m.text("On conflict")).Options(
			huh.NewOption(m.text("reject"), layout.Reject), huh.NewOption(m.text("replace"), layout.Replace),
		).Value(&m.draft.Paths.Layout.Conflict),
		huh.NewSelect[string]().Title(m.text("Output access")).Options(
			huh.NewOption(m.text("private"), layout.Private), huh.NewOption(m.text("group"), layout.Group),
		).Value(&m.draft.Paths.Layout.Access),
	}
}

func (m *model) fields(title string, fields ...huh.Field) tea.Cmd {
	keys := huh.NewDefaultKeyMap()
	for _, field := range []*key.Binding{&keys.Input.Prev, &keys.Input.Next, &keys.Input.Submit, &keys.Select.Prev,
		&keys.Select.Next, &keys.Select.Submit, &keys.Select.Up, &keys.Select.Down, &keys.Confirm.Prev, &keys.Confirm.Next,
		&keys.Confirm.Submit, &keys.Confirm.Toggle} {
		help := field.Help()
		field.SetHelp(help.Key, m.text(help.Desc))
	}
	m.form = huh.NewForm(huh.NewGroup(fields...).Title(title)).
		WithKeyMap(keys).
		WithTheme(huh.ThemeFunc(huh.ThemeBase16))
	m.form.WithWidth(max(8, m.width-4)).WithHeight(max(3, m.height-6))
	return m.form.Init()
}

func (m *model) review(request Request, detail string) tea.Cmd {
	m.draft = request
	m.confirm = false
	m.confirmBody = detail
	return m.fields(m.text("Review operation"),
		huh.NewConfirm().Title(m.text("Continue with this plan?")).Description(detail).
			Value(&m.confirm).Affirmative(m.text("Execute")).Negative(m.text("Back")))
}

func (m *model) cancelForm() {
	m.form = nil
	m.confirmBody = ""
	m.draft = Request{}
	m.refresh()
}

func (m *model) updateForm(message tea.Msg) tea.Cmd {
	form, cmd := m.form.Update(message)
	if next, ok := form.(*huh.Form); ok {
		m.form = next
	}
	switch m.form.State {
	case huh.StateAborted:
		m.cancelForm()
	case huh.StateCompleted:
		req := m.draft
		isReview := m.confirmBody != ""
		confirmed := m.confirm
		m.cancelForm()
		if isReview {
			if !confirmed {
				return nil
			}
			return m.dispatch(req)
		}
		switch req.Action {
		case Save, Setup:
			if err := req.Paths.Validate(); err != nil {
				m.result = safe(err.Error())
				m.refresh()
				return nil
			}
			preview, err := m.preview(req.Paths)
			if err != nil {
				m.result = safe(err.Error())
				m.refresh()
				return nil
			}
			current := m.current()
			detail := fmt.Sprintf("%s  %s · %s\n%s  %s · %s\n%s  %s\n%s",
				m.text("Current"), safe(current.FileDir), safe(m.layoutName(current)),
				m.text("Proposed"), safe(req.Paths.FileDir), safe(m.layoutName(req.Paths)),
				m.text("Preview"), safe(preview), m.text("Check directory access before starting. Settings require service restart."))
			return m.review(req, detail)
		case Install:
			plan := install.InstallationPlan(req.Paths.FileDir, req.Autostart)
			if m.snapshot.RetainedConfig {
				plan.State, plan.Spool = req.Paths.StatePath, req.Paths.SpoolDir
			}
			return m.review(req, formatResult(plan))
		default:
			return m.dispatch(req)
		}
	}
	return cmd
}

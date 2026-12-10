package console

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"
	"charm.land/huh/v2"
	"charm.land/lipgloss/v2"

	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/config"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/install"
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/operator"
)

type Action string

const (
	Inspect    Action = "inspect"
	Setup      Action = "setup"
	Save       Action = "settings"
	Check      Action = "doctor"
	Test       Action = "test-delivery"
	Logs       Action = "logs"
	Report     Action = "report"
	Install    Action = "install"
	Start      Action = "start"
	Stop       Action = "stop"
	Restart    Action = "restart"
	Enable     Action = "enable"
	Disable    Action = "disable"
	Remove     Action = "remove"
	FindUpdate Action = "check-update"
	Update     Action = "update"
	Recover    Action = "recover-update"
	Manual     Action = "manual"
)

type Request struct {
	Installed  bool
	Action     Action
	Paths      config.LocalPaths
	Token      string
	Autostart  bool
	Artifact   string
	Digest     string
	Update     install.UpdatePlan
	ReportPath string
}

type Result struct {
	Snapshot   *operator.Snapshot
	Diagnostic *operator.Diagnostic
	Test       *operator.TestResult
	Update     *install.UpdatePlan
	Logs       string
}

type Backend interface {
	Inspect(context.Context) (operator.Snapshot, error)
	NeedsPrivilege(Request) bool
	Authorize() *exec.Cmd
	Execute(context.Context, Request) (Result, error)
	Manual() (*exec.Cmd, error)
}

type tab int

const (
	overview tab = iota
	settings
	deliveries
	diagnostics
	maintenance
)

var tabs = []string{"Overview", "Settings", "Deliveries", "Diagnostics", "Maintenance"}

type model struct {
	ctx           context.Context
	backend       Backend
	version       string
	ru            bool
	tab           tab
	width, height int
	index         int
	snapshot      operator.Snapshot
	diagnostic    *operator.Diagnostic
	result        string
	form          *huh.Form
	draft         Request
	confirm       bool
	confirmBody   string
	busy          bool
	started       time.Time
	inspecting    bool
	loaded        bool
	window        viewport.Model
}

type resultMsg struct {
	request Request
	result  Result
	err     error
}
type inspectMsg struct {
	snapshot operator.Snapshot
	err      error
}
type sudoMsg struct {
	request Request
	err     error
}
type tickMsg struct{}

func New(ctx context.Context, backend Backend, language, version string) tea.Model {
	return &model{ctx: ctx, backend: backend, version: version, ru: language == "ru", width: 80, height: 24, window: viewport.New()}
}

func (m *model) Init() tea.Cmd {
	m.inspecting = true
	return tea.Batch(m.inspect(), tick())
}

func tick() tea.Cmd { return tea.Tick(2*time.Second, func(time.Time) tea.Msg { return tickMsg{} }) }
func (m *model) inspect() tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(m.ctx, 5*time.Second)
		defer cancel()
		snapshot, err := m.backend.Inspect(ctx)
		return inspectMsg{snapshot, err}
	}
}

func (m *model) Update(message tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := message.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
		m.resize()
		return m, nil
	case tickMsg:
		if m.busy {
			m.refresh()
		}
		if !m.inspecting && !m.busy {
			m.inspecting = true
			return m, tea.Batch(m.inspect(), tick())
		}
		return m, tick()
	case inspectMsg:
		m.inspecting = false
		if msg.err == nil {
			m.mergeSnapshot(msg.snapshot)
			if !m.loaded {
				m.loaded = true
				if !m.snapshot.Registered && !m.snapshot.Service.Installed && !m.snapshot.RetainedConfig && m.form == nil {
					return m, m.open(Setup)
				}
			}
			m.refresh()
		} else if m.result == "" {
			m.result = m.text("Unable to inspect Siphon")
			m.refresh()
		}
		return m, nil
	case sudoMsg:
		if msg.err != nil {
			m.busy = false
			m.result = m.text("Administrator action canceled or denied")
			m.refresh()
			m.window.GotoTop()
			return m, nil
		}
		return m, m.execute(msg.request)
	case resultMsg:
		m.busy = false
		return m, m.onResult(msg)
	case tea.KeyPressMsg:
		if msg.String() == "ctrl+c" {
			return m, tea.Quit
		}
		if m.form != nil {
			if msg.String() == "esc" {
				m.cancelForm()
				return m, nil
			}
			return m, m.updateForm(msg)
		}
		if m.busy {
			if msg.String() == "q" {
				return m, tea.Quit
			}
			return m, nil
		}
		switch msg.String() {
		case "q", "esc":
			return m, tea.Quit
		case "tab", "right":
			m.tab = (m.tab + 1) % tab(len(tabs))
			m.index = 0
			m.result = ""
			m.refresh()
			m.window.GotoTop()
		case "shift+tab", "left":
			m.tab = (m.tab + tab(len(tabs)) - 1) % tab(len(tabs))
			m.index = 0
			m.result = ""
			m.refresh()
			m.window.GotoTop()
		case "r":
			m.inspecting = true
			return m, m.inspect()
		case "up", "k":
			m.index = max(0, m.index-1)
			m.refresh()
			m.window.ScrollUp(1)
		case "down", "j":
			m.index = min(max(0, len(m.actions())-1), m.index+1)
			m.refresh()
			m.window.ScrollDown(1)
		case "enter":
			actions := m.actions()
			if len(actions) > 0 {
				return m, m.open(actions[min(m.index, len(actions)-1)])
			}
		default:
			var cmd tea.Cmd
			m.window, cmd = m.window.Update(msg)
			return m, cmd
		}
		return m, nil
	}
	if m.form != nil {
		return m, m.updateForm(message)
	}
	return m, nil
}

func (m *model) mergeSnapshot(next operator.Snapshot) {
	// A non-privileged poll can observe systemd before it can read the protected configuration.
	if (next.Service.Installed || next.RetainedConfig) && next.Managed == nil && m.snapshot.Managed != nil {
		next.Managed = m.snapshot.Managed
		next.Runtime = m.snapshot.Runtime
		next.Registered = m.snapshot.Registered
		next.Node, next.Feed, next.Destination = m.snapshot.Node, m.snapshot.Feed, m.snapshot.Destination
		next.SavedConfigVersion = m.snapshot.SavedConfigVersion
	}
	m.snapshot = next
}

func (m *model) dispatch(request Request) tea.Cmd {
	request.Installed = m.snapshot.Service.Installed
	m.busy = true
	m.started = time.Now()
	m.result = m.text("Operation in progress") + " · " + m.text(actionNames[request.Action])
	m.refresh()
	m.window.GotoTop()
	if request.Action == Manual {
		cmd, err := m.backend.Manual()
		if err != nil {
			return func() tea.Msg { return resultMsg{request: request, err: err} }
		}
		return tea.ExecProcess(cmd, func(err error) tea.Msg { return resultMsg{request: request, err: err} })
	}
	if m.backend.NeedsPrivilege(request) {
		return tea.ExecProcess(m.backend.Authorize(), func(err error) tea.Msg { return sudoMsg{request, err} })
	}
	return m.execute(request)
}

func (m *model) execute(request Request) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(m.ctx, 18*time.Minute)
		defer cancel()
		result, err := m.backend.Execute(ctx, request)
		return resultMsg{request, result, err}
	}
}

func (m *model) onResult(msg resultMsg) tea.Cmd {
	if msg.result.Snapshot != nil {
		m.mergeSnapshot(*msg.result.Snapshot)
	}
	if msg.result.Diagnostic != nil {
		m.diagnostic = msg.result.Diagnostic
		if m.tab != settings {
			m.tab = diagnostics
			m.index = 0
		}
	}
	if msg.err != nil {
		m.result = m.text("Operation failed") + "\n" + safe(msg.err.Error())
		m.refresh()
		m.window.GotoTop()
		return nil
	}
	m.result = m.text("Operation completed")
	switch msg.request.Action {
	case Setup:
		m.tab = settings
		m.index = 0
		m.result = m.text("Node enrolled. Check the connection or install the service.")
	case Save:
		m.diagnostic = nil
		if m.snapshot.Service.Installed {
			m.result = m.text("Settings saved. Start the service to apply them.")
		}
	case Update:
		if msg.request.Installed {
			m.result = m.text("Update queued on the host. Check its progress here.")
		} else {
			m.result = m.text("Program updated. Reopen the TUI to use the new version.")
		}
	case Report:
		m.result = m.text("Report saved") + "\n" + safe(msg.request.ReportPath)
	}
	if msg.result.Logs != "" {
		m.result = msg.result.Logs
	}
	if msg.result.Test != nil {
		m.result = fmt.Sprintf("%s\n%s\n\n%s\n%s\n\n%s",
			m.text("Isolated test path"), safe(msg.result.Test.TestPath), m.text("Equivalent output path"),
			safe(msg.result.Test.SamplePath), m.text("Test files are removed. Publish a test Dataset on a separate Feed to verify network delivery."))
	}
	if msg.result.Update != nil {
		req := Request{Action: Update, Update: *msg.result.Update}
		return m.review(req, m.text("Stop accepting deliveries, wait for drain, replace the binary and verify the service.")+"\n"+
			safe(msg.result.Update.Path)+"\nSHA-256 "+msg.result.Update.SHA256)
	}
	m.refresh()
	m.window.GotoTop()
	m.inspecting = true
	return m.inspect()
}

func (m *model) resize() {
	m.window.SoftWrap = true
	m.window.SetWidth(max(1, m.width-4))
	m.window.SetHeight(max(1, m.height-8))
	if m.form != nil {
		m.form.WithWidth(max(8, m.width-4)).WithHeight(max(3, m.height-6))
	}
	m.refresh()
}

func (m *model) refresh() { m.window.SetContent(m.body()) }

func (m *model) View() tea.View {
	header := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("6")).Render("STREAM MINER SIPHON") + "  " + safe(m.version)
	nav := []string{}
	for index, label := range tabs {
		if index == int(m.tab) {
			nav = append(nav, lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("6")).Render(m.text(label)))
		} else {
			nav = append(nav, m.text(label))
		}
	}
	hint := m.text("Tab: screen  ↑↓: select/scroll  Enter: open  R: refresh  Q: exit")
	body := m.window.View()
	if m.form != nil {
		body = lipgloss.NewStyle().MaxHeight(max(1, m.height-7)).Render(m.form.View())
		hint = m.text("Tab: next field  Enter: confirm  Esc: back")
	}
	navigation := strings.Join(nav, "  ·  ")
	if lipgloss.Width(navigation) > m.width-4 {
		navigation = nav[m.tab]
	}
	if lipgloss.Width(hint) > m.width-4 {
		hint = m.text("Tab: screen  ↑↓  Enter  R  Q")
		if m.form != nil {
			hint = m.text("Tab: field  Enter  Esc")
		}
	}
	title := lipgloss.NewStyle().MaxWidth(max(1, m.width-4)).Render(navigation)
	rule := strings.Repeat("─", max(1, m.width-4))
	view := tea.NewView(lipgloss.NewStyle().Padding(0, 2).Render(header + "\n" + title + "\n" + rule + "\n" + body + "\n" +
		lipgloss.NewStyle().MaxWidth(max(1, m.width-4)).Render(hint)))
	view.AltScreen = true
	return view
}

func safe(value string) string {
	return strings.Map(func(r rune) rune {
		if r < 32 || r == 127 {
			return -1
		}
		return r
	}, value)
}

func formatResult(value any) string {
	raw, _ := json.MarshalIndent(value, "", "  ")
	return string(raw)
}

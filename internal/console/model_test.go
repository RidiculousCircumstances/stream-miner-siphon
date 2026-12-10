package console

import (
	"context"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

func TestSmallRussianTerminalShowsActiveScreenAndExitHelp(t *testing.T) {
	m := New(context.Background(), nil, "ru", "0.2.0").(*model)
	m.tab = maintenance
	m.Update(tea.WindowSizeMsg{Width: 46, Height: 14})
	view := m.View()
	if !strings.Contains(view.Content, "Обслуживание") || !strings.Contains(view.Content, "Tab — экран") {
		t.Fatalf("compact view lost active tab or navigation: %q", view.Content)
	}
	if lipgloss.Width(view.Content) > 46 || lipgloss.Height(view.Content) > 14 {
		t.Fatalf("view exceeds terminal bounds: %q", view.Content)
	}
}

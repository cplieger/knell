package config

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/go/core/slogx/capture"
	"github.com/cplieger/go/webhook"
)

// setService replaces the service of setValidLoadEnv.
func setService(t *testing.T, env map[string]string) {
	t.Helper()
	setValidLoadEnv(t)
	unsetEnv(t, "NOTIFY_DISCORD_ADDRESS")
	for name, value := range env {
		t.Setenv(name, value)
	}
}

func TestLoad_reads_the_service_its_variables_name(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(file, []byte("tk_1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		env     map[string]string
		service string
		values  map[string]string
		servers []string
	}{
		"Discord": {
			env:     map[string]string{"NOTIFY_DISCORD_ADDRESS": "https://discord.example/api/webhooks/1/a?thread_id=2"},
			service: "discord",
			values:  map[string]string{"address": "https://discord.example/api/webhooks/1/a?thread_id=2"},
			servers: []string{"https://discord.example"},
		},
		"ntfy at home, the token from a file": {
			env: map[string]string{
				"NOTIFY_NTFY_ADDRESS": "http://127.0.0.1:8080", "NOTIFY_NTFY_TOPIC": "tocsin", "NOTIFY_NTFY_KEY_FILE": file,
			},
			service: "ntfy",
			values:  map[string]string{"address": "http://127.0.0.1:8080", "topic": "tocsin", "key": "tk_1"},
			servers: []string{"http://127.0.0.1:8080"},
		},
		"signs nobody sees at the ends": {
			env:     map[string]string{"NOTIFY_DISCORD_ADDRESS": "\ufeff https://discord.example/a\u200b\n"},
			service: "discord",
			values:  map[string]string{"address": "https://discord.example/a"},
			servers: []string{"https://discord.example"},
		},
		"a hyphen in the service is an underscore": {
			env:     map[string]string{"NOTIFY_HOME_ASSISTANT_ADDRESS": "http://ha.lan:8123/api/webhook/tocsin"},
			service: "home-assistant",
			values:  map[string]string{"address": "http://ha.lan:8123/api/webhook/tocsin"},
			servers: []string{"http://ha.lan:8123"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			setService(t, tc.env)
			cfg, err := Load(t.Context(), "")
			if err != nil {
				t.Fatalf("Load() = %v, want nil", err)
			}
			if got := serviceNames(cfg.Services); !slices.Equal(got, []string{tc.service}) {
				t.Fatalf("services = %q, want %q", got, tc.service)
			}
			service := cfg.Services[0]
			if len(service.Values) != len(tc.values) {
				t.Errorf("Load() set %d values, want %d", len(service.Values), len(tc.values))
			}
			for id, want := range tc.values {
				if got := service.Values[id].Reveal(); got != want {
					t.Errorf("value %s = %q, want %q", id, got, want)
				}
			}
			if !service.Reach.Home || !slices.Equal(service.Reach.Servers, tc.servers) {
				t.Errorf("reach = %+v, want home and %q", service.Reach, tc.servers)
			}
		})
	}
}

func TestLoad_leaves_out_what_cannot_work_and_never_quotes_a_value(t *testing.T) {
	const secret = "sentinel"
	const hook = "https://d.example/a"
	for name, tc := range map[string]struct {
		env      map[string]string
		says     string
		services []string
	}{
		"no service":    {nil, "", nil},
		"two services":  {map[string]string{"NOTIFY_DISCORD_ADDRESS": hook, "NOTIFY_NTFY_TOPIC": secret}, "", []string{"discord", "ntfy"}},
		"mistyped name": {map[string]string{"NOTIFY_DISCORD_ADDRESS": hook, "NOTIFY_NTFY_TOPC": secret}, "name=NOTIFY_NTFY_TOPC", []string{"discord"}},
		"needed field missing": {
			map[string]string{"NOTIFY_DISCORD_ADDRESS": hook, "NOTIFY_NTFY_KEY": secret}, "NOTIFY_NTFY_TOPIC is needed", []string{"discord"},
		},
		"blank value": {
			map[string]string{"NOTIFY_NTFY_TOPIC": secret, "NOTIFY_NTFY_KEY": " "}, "NOTIFY_NTFY_KEY is blank", nil,
		},
		"secret file missing": {
			map[string]string{"NOTIFY_NTFY_TOPIC": secret, "NOTIFY_NTFY_KEY_FILE": "/" + secret}, "NOTIFY_NTFY_KEY_FILE could not be read", nil,
		},
		"no address":           {map[string]string{"NOTIFY_DISCORD_ADDRESS": secret}, "NOTIFY_DISCORD_ADDRESS is malformed", nil},
		"no path":              {map[string]string{"NOTIFY_DISCORD_ADDRESS": "https://" + secret + ".example/"}, "NOTIFY_DISCORD_ADDRESS has no path", nil},
		"login in the address": {map[string]string{"NOTIFY_DISCORD_ADDRESS": "https://bob:" + secret + "@d.example/a"}, "NOTIFY_DISCORD_ADDRESS is malformed", nil},
		"http to Discord": {
			map[string]string{"NOTIFY_DISCORD_ADDRESS": "http://discord.com/api/webhooks/1/" + secret}, "NOTIFY_DISCORD_ADDRESS begins with http://", nil,
		},
		"http to Discord's test version, beside a service that works": {
			map[string]string{"NOTIFY_DISCORD_ADDRESS": "http://Canary.Discord.com./api/webhooks/1/" + secret, "NOTIFY_NTFY_TOPIC": secret},
			"NOTIFY_DISCORD_ADDRESS begins with http://",
			[]string{"ntfy"},
		},
		"http to Slack": {
			map[string]string{"NOTIFY_SLACK_ADDRESS": "http://hooks.slack.com/services/" + secret}, "NOTIFY_SLACK_ADDRESS begins with http://", nil,
		},
		"http to a public address": {
			map[string]string{"NOTIFY_GENERIC_ADDRESS": "http://1.1.1.1/" + secret}, "NOTIFY_GENERIC_ADDRESS begins with http://", nil,
		},
		"http to a public IPv6 address": {
			map[string]string{"NOTIFY_GENERIC_ADDRESS": "http://[2606:4700:4700::1111]:8080/" + secret}, "NOTIFY_GENERIC_ADDRESS begins with http://", nil,
		},
		"sign that shows as nothing in the address": {
			map[string]string{"NOTIFY_DISCORD_ADDRESS": hook + "\ufe0f/" + secret}, "NOTIFY_DISCORD_ADDRESS holds a space or a sign that does not show", nil,
		},
		"sign that does not show before the address": {
			map[string]string{"NOTIFY_DISCORD_ADDRESS": "\u3164" + hook + "/" + secret}, "NOTIFY_DISCORD_ADDRESS holds a space or a sign that does not show", nil,
		},
		"sign that does not show in the address": {
			map[string]string{"NOTIFY_DISCORD_ADDRESS": hook + "\u200b/" + secret}, "NOTIFY_DISCORD_ADDRESS holds a space or a sign that does not show", nil,
		},
		"number that is none":     {map[string]string{"NOTIFY_DISCORD_ADDRESS": hook, "NOTIFY_DISCORD_THREAD": secret}, "NOTIFY_DISCORD_THREAD is refused (pattern)", nil},
		"unknown name in a title": {map[string]string{"NOTIFY_DISCORD_ADDRESS": hook, "NOTIFY_DISCORD_TITLE": "{{" + secret + "}}"}, "NOTIFY_DISCORD_TITLE holds a name in braces", nil},
	} {
		t.Run(name, func(t *testing.T) {
			setService(t, tc.env)
			var logs bytes.Buffer
			capture.SwapDefault(t, slog.New(slog.NewTextHandler(&logs, nil)))
			cfg, err := Load(t.Context(), "")
			if got := serviceNames(cfg.Services); !slices.Equal(got, tc.services) {
				t.Errorf("services = %q, want %q", got, tc.services)
			}
			text := logs.String()
			if tc.services == nil {
				if err == nil || !strings.Contains(err.Error(), "no service for the notices is left") {
					t.Fatalf("Load() = %v, want a refusal: tocsin could tell nobody anything", err)
				}
				text += err.Error()
			} else if err != nil {
				t.Fatalf("Load() = %v, want nil: the other service works", err)
			}
			if left := len(cfg.LeftOut); (left > 0) != strings.Contains(text, "notify.service.left_out") || left > 1 {
				t.Errorf("LeftOut = %q, log = %q, want the one that is named", cfg.LeftOut, text)
			}
			if !strings.Contains(text, tc.says) {
				t.Errorf("log = %q, want %q in it", text, tc.says)
			}
			if strings.Contains(text, secret) {
				t.Errorf("log %q quotes the value", text)
			}
		})
	}
}

// A name may lead to a server at home whatever it looks like, and through a proxy a
// public one can be reached, so only the send can judge it.
func TestLoad_takes_http_where_a_notice_may_arrive(t *testing.T) {
	for _, address := range []string{
		"http://192.168.1.5:8080/hook", "http://100.64.0.7/hook", "http://[fd12::5]/hook", "http://127.0.0.1/hook",
		"http://push/hook", "http://push.lan/hook", "http://push.example.com/hook", "http://relay.discord.com/hook", "http://ntfy.sh/hook", "http://discord.com.example.com/hook",
	} {
		t.Run(strings.ReplaceAll(address, "/", " "), func(t *testing.T) {
			setService(t, map[string]string{"NOTIFY_GENERIC_ADDRESS": address})
			cfg, err := Load(t.Context(), "")
			if err != nil || len(cfg.LeftOut) != 0 {
				t.Errorf("Load() = %v, left out %q, want the service on", err, cfg.LeftOut)
			}
		})
	}
}

// tocsin watches whatever state its folder is in.
func TestLoad_goes_on_without_a_folder_it_cannot_read(t *testing.T) {
	folder := filepath.Join(t.TempDir(), "webhooks")
	if err := os.WriteFile(folder, nil, 0o600); err != nil { // no folder, also for root
		t.Fatal(err)
	}
	setService(t, map[string]string{"NOTIFY_DISCORD_ADDRESS": "https://discord.example/hook"})
	rec := capture.Default(t)
	cfg, err := Load(t.Context(), folder)
	if got := serviceNames(cfg.Services); err != nil || !slices.Equal(got, []string{"discord"}) {
		t.Errorf("Load() = services %q, %v, want discord", got, err)
	}
	if !rec.HasAttr("notify.templates.unusable", "folder", folder) {
		t.Errorf("log = %v, want the folder named", rec.Messages())
	}
}

// A key is the service's own and may end in a space. The file it came from is
// named when it is wrong.
func TestLoad_keeps_a_key_as_it_is_and_names_its_file(t *testing.T) {
	setService(t, map[string]string{"NOTIFY_GOTIFY_ADDRESS": " https://push.example ", "NOTIFY_GOTIFY_KEY": "key "})
	cfg, err := Load(t.Context(), "")
	if err != nil || cfg.Services[0].Values["key"].Reveal() != "key " || cfg.Services[0].Values["address"].Reveal() != "https://push.example" {
		t.Errorf("Load() = %+v, %v, want the key with its space and the address without", cfg.Services, err)
	}

	file := filepath.Join(t.TempDir(), "url")
	if err := os.WriteFile(file, []byte("none"), 0o600); err != nil {
		t.Fatal(err)
	}
	unsetEnv(t, "NOTIFY_GOTIFY_ADDRESS")
	unsetEnv(t, "NOTIFY_GOTIFY_KEY")
	setService(t, map[string]string{"NOTIFY_DISCORD_ADDRESS_FILE": file})
	rec := capture.Default(t)
	if _, err := Load(t.Context(), ""); err == nil || !rec.AttrContains("notify.service.left_out", "reason", "NOTIFY_DISCORD_ADDRESS_FILE is malformed") {
		t.Errorf("Load() = %v, log = %v, want the file's variable named", err, rec.Messages())
	}
}

func TestLoad_reads_a_value_given_twice_once(t *testing.T) {
	setService(t, map[string]string{"NOTIFY_NTFY_TOPIC": "tocsin", "NOTIFY_NTFY_KEY": "x", "NOTIFY_NTFY_KEY_FILE": "/sentinel"})
	rec := capture.Default(t)
	if _, err := Load(t.Context(), ""); err == nil {
		t.Fatal("Load() = nil, want a refusal: the file wins and is missing")
	}
	for _, line := range []string{"envx.secret.key_ignored", "notify.service.left_out"} {
		if n := rec.CountLevel(slog.LevelWarn, line); n != 1 {
			t.Errorf("%d lines %q, want 1: %v", n, line, rec.Messages())
		}
	}
}

func TestLoad_takes_the_operators_own_templates(t *testing.T) {
	folder := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(folder, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("my-chat.json", `{"version":1,"name":"My chat","fields":[{"id":"address","kind":"address","name":"URL","needed":true}],
		"request":{"address":"{{my.address}}","body":{"text":"{{title}}"}}}`)
	write("discord.json", `{"version":1}`)

	setService(t, map[string]string{"NOTIFY_MY_CHAT_ADDRESS": "https://chat.example/hook"})
	cfg, err := Load(t.Context(), folder)
	if got := serviceNames(cfg.Services); err != nil || !slices.Equal(got, []string{"my-chat"}) {
		t.Fatalf("Load() = services %q, %v, want my-chat", got, err)
	}

	// A broken file takes the template it replaces away, and the log names it.
	unsetEnv(t, "NOTIFY_MY_CHAT_ADDRESS")
	setService(t, map[string]string{"NOTIFY_DISCORD_ADDRESS": "https://discord.example/hook"})
	rec := capture.Default(t)
	cfg, err = Load(t.Context(), folder)
	if err == nil || !strings.Contains(err.Error(), "no service for the notices is left") {
		t.Errorf("Load() = %v, want a refusal: its template is broken", err)
	}
	if !slices.Equal(cfg.LeftOut, []string{"discord"}) || !rec.HasAttr("notify.service.left_out", "service", "discord") {
		t.Errorf("LeftOut = %q, log = %v, want Discord, so what it has to be told is kept", cfg.LeftOut, rec.Messages())
	}
	if !rec.HasAttr("notify.template.refused", "file", "discord.json") {
		t.Errorf("log = %v, want the broken file named", rec.Messages())
	}
}

// TestTheDocsNameEveryVariable fails when go/webhook brings a service or a field
// that docs/configuration.md does not list.
func TestTheDocsNameEveryVariable(t *testing.T) {
	page, err := os.ReadFile("../../docs/configuration.md")
	if err != nil {
		t.Fatal(err)
	}
	templates, _ := webhook.Load(t.Context(), "")
	for _, template := range templates.All() {
		for _, field := range template.Fields() {
			if field.ID == "title" || field.ID == "content" {
				continue // told once for all
			}
			key, ok := notifyKey(template.ID, field.ID)
			if !ok || !strings.Contains(string(page), "`"+key.String()+"`") {
				t.Errorf("docs/configuration.md does not name the variable of %s in %s", field.ID, template.ID)
			}
		}
	}
}

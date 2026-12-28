package config

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"slices"
	"strings"

	"github.com/cplieger/go/envx/v3"
	"github.com/cplieger/go/errcode"
	"github.com/cplieger/go/masked"
	"github.com/cplieger/go/webhook"
)

// Service is where knell's notices go: a go/webhook template with the values of
// the operator's variables.
type Service struct {
	Values   webhook.Values
	Template webhook.Template
	Reach    webhook.Reach
}

// discordKey is the address of the discord template. Every other field's
// variable is NOTIFY_, the template and the field, as notifyKey builds it.
var discordKey = envx.K("DISCORD_WEBHOOK_URL")

const notifyPrefix = "NOTIFY_"

// notifyKey is the variable of one field, false for one whose name is longer
// than envx takes.
func notifyKey(template, field string) (envx.Key, bool) {
	if template == "discord" && field == "address" {
		return discordKey, true
	}
	key, err := envx.KeyOf(notifyPrefix, strings.ToUpper(strings.ReplaceAll(template, "-", "_")+"_"+field))
	return key, err == nil
}

// notifyField is what one variable sets.
type notifyField struct {
	template, id string
	key          envx.Key
}

// loadServices reads the services whose variables are set, sorted by name. folder
// holds the operator's own templates and may be missing. What cannot work is left
// out and logged, so one wrong letter does not take the other notices along. With
// no service left knell could tell nobody anything, so that is an error.
func loadServices(ctx context.Context, folder string) ([]Service, error) {
	templates, problems := webhook.Load(ctx, folder)
	for _, p := range problems {
		slog.Warn("notify.template.refused", "file", p.File, "place", p.Place, "reason", p.Reason)
	}
	fields := map[string]notifyField{}
	for _, t := range templates.All() {
		for _, f := range t.Fields() {
			if key, ok := notifyKey(t.ID, f.ID); ok {
				fields[key.String()] = notifyField{template: t.ID, id: f.ID, key: key}
			}
		}
	}
	warnUnknown(fields)
	var services []Service
	values := notifyValues(fields)
	for _, id := range slices.Sorted(maps.Keys(values)) {
		template, _ := templates.Get(id)
		service, err := checkService(&template, values[id])
		if err != nil {
			slog.Warn("notify.service.left_out", "service", id, "reason", err)
			continue
		}
		services = append(services, service)
	}
	if len(services) == 0 {
		return nil, errors.New("no service for the notices is left. Set DISCORD_WEBHOOK_URL, or the variables of another service, such as NOTIFY_NTFY_TOPIC. What is wrong with one that is set stands in the log above")
	}
	return services, nil
}

// notifyValues reads every variable of a field that is set, by template. A
// service with one that cannot be read is left out: without its key each notice
// would fail.
func notifyValues(fields map[string]notifyField) map[string]webhook.Values {
	values := map[string]webhook.Values{}
	unusable := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		_, plain := os.LookupEnv(name)
		_, file := os.LookupEnv(name + "_FILE")
		if !plain && !file {
			continue
		}
		field := fields[name]
		blank := fmt.Errorf("%s is blank. Give it a value, or remove it", field.key)
		value, _, err := resolveSecret(field.key, blank, blank)
		if err != nil {
			slog.Warn("notify.service.left_out", "service", field.template, "reason", err)
			unusable[field.template] = true
			continue
		}
		if values[field.template] == nil {
			values[field.template] = webhook.Values{}
		}
		values[field.template][field.id] = masked.NewSecret(value)
	}
	maps.DeleteFunc(values, func(template string, _ webhook.Values) bool { return unusable[template] })
	return values
}

// warnUnknown names each variable that looks like a field's and is none.
func warnUnknown(fields map[string]notifyField) {
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		base := strings.TrimSuffix(name, "_FILE")
		_, known := fields[name]
		_, knownFile := fields[base]
		if !known && !knownFile && (strings.HasPrefix(name, notifyPrefix) || base == discordKey.String()) {
			slog.Warn("notify.variable.unknown", "name", name, "effect", "it is ignored. The name is NOTIFY_, the service and its field, such as NOTIFY_NTFY_TOPIC")
		}
	}
}

// checkService judges the values. The operator's own address may be a server at
// home, or one on knell's own machine, which go/webhook wants named.
func checkService(t *webhook.Template, values webhook.Values) (Service, error) {
	s := Service{Template: *t, Values: values, Reach: webhook.Reach{Home: true}}
	for _, f := range t.Fields() {
		if f.Kind != webhook.KindAddress {
			continue
		}
		if u, err := url.Parse(strings.TrimSpace(values[f.ID].Reveal())); err == nil {
			u.RawQuery = ""
			s.Reach.Servers = append(s.Reach.Servers, u.String())
		}
	}
	bad, ok := errors.AsType[errcode.FieldErrors](t.Check(values, s.Reach))
	if !ok {
		return s, nil
	}
	parts := make([]string, len(bad))
	for i, f := range bad {
		parts[i] = refusedValue(t.ID, strings.TrimPrefix(f.Path, "values."), f.Code)
	}
	return Service{}, errors.New(strings.Join(parts, ". "))
}

// refusedValue names the variable and what is wrong with it, never its value.
func refusedValue(template, field string, code errcode.Code) string {
	name := "the " + template + " template"
	if key, ok := notifyKey(template, field); ok && field != "values" {
		name = key.String()
	}
	switch code {
	case errcode.FieldRequired:
		return name + " is needed"
	case errcode.FieldMalformed:
		return name + " is malformed. An address is written in full, such as https://ntfy.example.com, without a user name or a #"
	case errcode.FieldUnknown:
		return name + " holds a name in braces that no message has"
	default:
		return name + " is refused (" + string(code) + ")"
	}
}

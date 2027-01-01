package config

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strings"
	"unicode"

	"github.com/cplieger/go/core/envx"
	"github.com/cplieger/go/core/errcode"
	"github.com/cplieger/go/core/masked"
	"github.com/cplieger/go/ssrf/v2"
	"github.com/cplieger/go/webhook"
)

// Service is where tocsin's notices go: a go/webhook template with the values of
// the operator's variables.
type Service struct {
	Values   webhook.Values
	Template webhook.Template
	Reach    webhook.Reach
}

// discordKey is the address of the discord template. Every other field's
// variable is NOTIFY_, the template and the field, as notifyKey builds it.
var discordKey = envx.K("DISCORD_WEBHOOK_URL")

const (
	notifyPrefix = "NOTIFY_"
	discord      = "discord"
)

// notifyKey is the variable of one field, false for one whose name is longer
// than envx takes.
func notifyKey(template, field string) (envx.Key, bool) {
	if template == discord && field == "address" {
		return discordKey, true
	}
	key, err := envx.KeyOf(notifyPrefix, strings.ToUpper(strings.ReplaceAll(template, "-", "_")+"_"+field))
	return key, err == nil
}

// notifyField is what one variable sets.
type notifyField struct {
	template, id string
	kind         webhook.FieldKind
	key          envx.Key
}

// loadServices reads the services whose variables are set, sorted by name. folder
// holds the operator's own templates and may be missing. A service that cannot
// work is in leftOut and logged, so one wrong letter does not take the other
// notices along. With no service left tocsin could tell nobody anything, so that is
// an error.
func loadServices(ctx context.Context, folder string) (services []Service, leftOut, ignored []string, err error) {
	templates, broken := loadTemplates(ctx, folder)
	fields := map[string]notifyField{}
	for _, t := range templates.All() {
		for _, f := range t.Fields() {
			if key, ok := notifyKey(t.ID, f.ID); ok {
				fields[key.String()] = notifyField{template: t.ID, id: f.ID, kind: f.Kind, key: key}
			}
		}
	}
	leftOut, ignored = unknownVariables(fields, broken)
	values, unread := notifyValues(fields)
	for _, id := range slices.Sorted(maps.Keys(values)) {
		template, _ := templates.Get(id)
		service, err := checkService(&template, values[id], unread[id])
		if err != nil {
			slog.Warn("notify.service.left_out", "service", id, "reason", err)
			leftOut = append(leftOut, id)
			continue
		}
		services = append(services, service)
	}
	if len(services) == 0 {
		return nil, leftOut, ignored, errors.New("no service for the notices is left. Set DISCORD_WEBHOOK_URL, or the variables of another service, such as NOTIFY_NTFY_TOPIC. What is wrong with one that is set stands in the log above")
	}
	return services, leftOut, ignored, nil
}

// loadTemplates returns the templates that come along and the operator's own. A
// folder that cannot be read costs only the own ones: tocsin watches, whatever
// state its folder is in. broken names the templates whose file is refused.
func loadTemplates(ctx context.Context, folder string) (templates *webhook.Templates, broken []string) {
	templates, problems := webhook.Load(ctx, folder)
	for _, p := range problems {
		if p.File == "" {
			slog.Warn("notify.templates.unusable", "folder", folder, "reason", p.Reason, "effect", "only the templates that come with tocsin are there")
			templates, _ = webhook.Load(ctx, "")
			return templates, nil
		}
		slog.Warn("notify.template.refused", "file", p.File, "place", p.Place, "reason", p.Reason)
		broken = append(broken, strings.TrimSuffix(p.File, ".json"))
	}
	return templates, broken
}

// unreadField is a field whose variable is set and cannot be read.
type unreadField struct {
	err error
	id  string
}

// notifyValues reads every variable of a field that is set, by template. unread has
// those that cannot be read: without its key each notice of a service would fail.
func notifyValues(fields map[string]notifyField) (values map[string]webhook.Values, unread map[string][]unreadField) {
	values, unread = map[string]webhook.Values{}, map[string][]unreadField{}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		_, plain := os.LookupEnv(name)
		_, file := os.LookupEnv(name + "_FILE")
		if !plain && !file {
			continue
		}
		field := fields[name]
		if values[field.template] == nil {
			values[field.template] = webhook.Values{}
		}
		blank := fmt.Errorf("%s is blank. Give it a value, or remove it", field.key)
		value, _, err := resolveSecret(field.key, blank, blank)
		if err != nil {
			unread[field.template] = append(unread[field.template], unreadField{id: field.id, err: err})
			continue
		}
		if field.kind == webhook.KindAddress {
			value = strings.TrimFunc(value, unseen)
		}
		values[field.template][field.id] = masked.NewSecret(value)
	}
	return values, unread
}

// unseen reports what an address picks up at its ends when it is copied out of a
// page: spaces and signs that do not print. A key keeps them, they may be its own.
func unseen(c rune) bool { return c == ' ' || !unicode.IsPrint(c) }

// unseenInside is unseen with the signs that count as printing and still show as
// nothing, such as a variation selector.
func unseenInside(c rune) bool {
	return unseen(c) || unicode.In(c, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector)
}

// unknownVariables names each variable that looks like a field's and is none, and
// returns the services among them whose own template is broken, and the names of the
// others, which are ignored.
func unknownVariables(fields map[string]notifyField, broken []string) (leftOut, ignored []string) {
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		base := strings.TrimSuffix(name, "_FILE")
		_, known := fields[name]
		_, knownFile := fields[base]
		if known || knownFile || !strings.HasPrefix(name, notifyPrefix) && base != discordKey.String() {
			continue
		}
		if i := slices.IndexFunc(broken, func(template string) bool { return names(base, template) }); i >= 0 {
			if !slices.Contains(leftOut, broken[i]) {
				slog.Warn("notify.service.left_out", "service", broken[i], "reason", "its template is refused")
				leftOut = append(leftOut, broken[i])
			}
			continue
		}
		slog.Warn("notify.variable.unknown", "name", name, "effect", "it is ignored. The name is NOTIFY_, the service and its field, such as NOTIFY_NTFY_TOPIC")
		ignored = append(ignored, name)
	}
	return leftOut, ignored
}

// names reports whether variable would set a field of template.
func names(variable, template string) bool {
	return template == discord && variable == discordKey.String() ||
		strings.HasPrefix(variable, notifyPrefix+strings.ToUpper(strings.ReplaceAll(template, "-", "_"))+"_")
}

// checkService judges the values, and names every field that is wrong once: one of
// unread is not missing too. The operator's own address may be a server at home, or
// one on tocsin's own machine, which go/webhook wants named.
func checkService(t *webhook.Template, values webhook.Values, unread []unreadField) (Service, error) {
	var wrong []string
	told := map[string]bool{}
	tell := func(field, text string) {
		wrong = append(wrong, text)
		told[field] = true
	}
	for _, f := range unread {
		tell(f.id, f.err.Error())
	}
	s := Service{Template: *t, Values: values, Reach: webhook.Reach{Home: true}}
	for _, f := range t.Fields() {
		if f.Kind != webhook.KindAddress {
			continue
		}
		server, fault := judgeAddress(t.ID, values[f.ID].Reveal())
		if fault != "" {
			key, _ := notifyKey(t.ID, f.ID) // a field with a value has one
			tell(f.ID, setBy(key)+" "+fault)
		}
		if server != "" {
			s.Reach.Servers = append(s.Reach.Servers, server)
		}
	}
	bad, _ := errors.AsType[errcode.FieldErrors](t.Check(values, s.Reach))
	for _, f := range bad {
		if field := strings.TrimPrefix(f.Path, "values."); !told[field] {
			wrong = append(wrong, refusedValue(t.ID, field, f.Code))
		}
	}
	if len(wrong) > 0 {
		return Service{}, errors.New(strings.Join(wrong, ". "))
	}
	return s, nil
}

// judgeAddress returns the server of address, and as fault what go/webhook's own
// check does not say. Both are "" for an address that check refuses.
func judgeAddress(template, address string) (server, fault string) {
	if strings.ContainsFunc(address, unseenInside) {
		return "", "holds a space or a sign that does not show. Copy the address again. If the sign belongs to it, write it percent-encoded"
	}
	u, err := url.Parse(address)
	if err != nil || u.Host == "" {
		return "", ""
	}
	server = u.Scheme + "://" + u.Host
	switch {
	case u.Scheme == "http" && neverByHTTP(u.Hostname()):
		return server, "begins with http://. A server on the internet is reached with https:// alone"
	case template == discord && strings.Trim(u.Path, "/") == "":
		return server, "has no path. Discord gives the whole webhook URL, such as https://discord.com/api/webhooks/1234/abcd"
	}
	return server, ""
}

// httpsOnly answer http with a redirect, which go/webhook never follows.
var httpsOnly = []string{"discord.com", "canary.discord.com", "ptb.discord.com", "discordapp.com", "hooks.slack.com"}

// neverByHTTP reports whether no notice can reach host by http: go/webhook refuses a
// public address, and Reach.Home keeps its Check from saying so. Any other name may
// lead home, or go through a proxy, which only the send shows.
func neverByHTTP(host string) bool {
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if addr, err := netip.ParseAddr(host); err == nil {
		return ssrf.IsPublicAddr(addr.Unmap())
	}
	return slices.Contains(httpsOnly, host)
}

// refusedValue names the variable and what is wrong with it, never its value.
func refusedValue(template, field string, code errcode.Code) string {
	name := "the " + template + " template"
	if key, ok := notifyKey(template, field); ok && field != "values" {
		name = setBy(key)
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

// setBy is the variable a value of key came from: the file wins.
func setBy(key envx.Key) string {
	if _, ok := os.LookupEnv(key.String() + "_FILE"); ok {
		return key.String() + "_FILE"
	}
	return key.String()
}

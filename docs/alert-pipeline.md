# Watching your alert pipeline

This page shows how to make tocsin tell you when your Prometheus or Loki alert pipeline stops delivering. It is for operators who run Alertmanager and want to hear when it goes quiet.

tocsin can tell you when your alert pipeline itself stops, whether the rule evaluator, the metric store or Alertmanager failed. Keep one rule always firing and have Alertmanager deliver it to a tocsin beat. Then tocsin tells you when those deliveries stop. tocsin never sends through Alertmanager, so it still reaches you when Alertmanager is the part that died.

1. Add a beat for the pipeline to `BEATS`, such as `pipeline-watchdog:20m`.
2. Add a rule that always fires to your ruler:

   ```yaml
   groups:
     - name: pipeline-watch
       rules:
         - alert: Watchdog
           expr: vector(1)
           labels:
             severity: none
           annotations:
             summary: "Always firing, so tocsin hears from the alert pipeline while it works"
   ```

3. Route it to a webhook receiver for the beat, first in your Alertmanager `route`, and set `repeat_interval` below the beat's deadline. Alertmanager's default `repeat_interval` is 4h, so a 20-minute beat would page between repeats.

   ```yaml
   route:
     routes:
       - matchers: ['alertname="Watchdog"']
         receiver: tocsin
         group_wait: 0s
         group_interval: 1m
         repeat_interval: 5m
   receivers:
     - name: tocsin
       webhook_configs:
         - url: http://tocsin:29330/api/beats/pipeline-watchdog/ping
           send_resolved: false
           http_config:
             authorization:
               type: Bearer
               credentials_file: /etc/alertmanager/tocsin_beat_token
   ```

   The file holds the token of the `pipeline-watchdog` line in `TOCSIN_BEAT_TOKENS`. tocsin ignores the request body, so Alertmanager's webhook payload is fine. List the name in the URL, here `tocsin`, in `ALLOWED_HOSTS`.

With more than one ruler, give each its own always-firing rule, route and beat, so the notice names the ruler that went quiet.

The alert rules that watch tocsin itself are in [Monitoring and alerts](monitoring.md#alerting).

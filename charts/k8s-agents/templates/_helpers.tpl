{{- define "k8s-agents.name" -}}
{{- default "session-hub" .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "k8s-agents.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- include "k8s-agents.name" . -}}
{{- end -}}
{{- end -}}

{{- define "k8s-agents.labels" -}}
app.kubernetes.io/name: {{ include "k8s-agents.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: k8s-agents
{{- end -}}

{{- define "k8s-agents.selectorLabels" -}}
app.kubernetes.io/name: {{ include "k8s-agents.name" . }}
{{- end -}}

{{- /* Opt-in ingestor topology (issue #521): name of the ingestor Deployment
       / Service. Deliberately NOT labeled with the hub's
       app.kubernetes.io/name selector label: the hub Deployment's selector
       must never match ingestor pods (two controllers may not claim the
       same pods), so the ingestor carries its own name label. */}}
{{- define "k8s-agents.ingestorName" -}}
{{- printf "%s-ingestor" (include "k8s-agents.fullname" .) -}}
{{- end -}}

{{- define "k8s-agents.ingestorLabels" -}}
app.kubernetes.io/name: {{ include "k8s-agents.ingestorName" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: k8s-agents
app.kubernetes.io/component: ingestor
{{- end -}}

{{- define "k8s-agents.ingestorSelectorLabels" -}}
app.kubernetes.io/name: {{ include "k8s-agents.ingestorName" . }}
app.kubernetes.io/component: ingestor
{{- end -}}

{{- /* Unique prefix for envoy-backend resources in sandboxNamespace (issue
     #368): combines .Release.Name with the release fullname so two
     default-value k8s-agents releases sharing one sandbox namespace do not
     collide on decision-point ServiceAccount/Role/RoleBinding/ConfigMap
     names. */}}
{{- /* Opt-in bundled oauth2-proxy (issue #853): name of the front-end
       Deployment / Service. Deliberately NOT labeled with the hub's
       app.kubernetes.io/name selector label: the hub Deployment's selector
       must never match oauth2-proxy pods (same rationale as
       k8s-agents.ingestorName — two controllers may not claim the same
       pods). */}}
{{- define "k8s-agents.oauth2ProxyName" -}}
{{- printf "%s-oauth2-proxy" (include "k8s-agents.fullname" .) -}}
{{- end -}}

{{- define "k8s-agents.oauth2ProxyLabels" -}}
app.kubernetes.io/name: {{ include "k8s-agents.oauth2ProxyName" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: k8s-agents
app.kubernetes.io/component: oauth2-proxy
{{- end -}}

{{- define "k8s-agents.oauth2ProxySelectorLabels" -}}
app.kubernetes.io/name: {{ include "k8s-agents.oauth2ProxyName" . }}
app.kubernetes.io/component: oauth2-proxy
{{- end -}}

{{- define "k8s-agents.envoySandboxPrefix" -}}
{{- printf "%s-%s" .Release.Name (include "k8s-agents.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- /* Issue #852: unified top-level `users:` list. Merges .Values.users with
       the flat allowlist fields (auth.allowedUsers, auth.adminUsers,
       notify.slack.allowedUsers, notify.slack.userMap) and validates the
       combination at render time, emitting a JSON object the callers parse
       with `fromJson`:
         allowedUsers:      list of GitHub logins (SESSION_AUTH_ALLOWED_USERS)
         adminUsers:        list of GitHub logins (SESSION_AUTH_ADMIN_USERS)
         slackAllowedUsers: comma-joined Slack member IDs (SLACK_ALLOWED_USERS)
         slackUserMap:      comma-joined memberID:login pairs (SLACK_USER_MAP)
       With `users:` empty the output matches the flat fields' env values
       (entries are trimmed/deduped in normalization, functionally identical
       in Go), so existing installs upgrade unchanged. */}}
{{- define "k8s-agents.usersResolved" -}}
{{- $users := .Values.users | default list -}}
{{- $flatAllowed := .Values.auth.allowedUsers | default list -}}
{{- $flatAdmin := .Values.auth.adminUsers | default list -}}
{{- $flatSlackIDs := .Values.notify.slack.allowedUsers | default "" -}}
{{- $flatUserMap := .Values.notify.slack.userMap | default "" -}}
{{- /* Flat SLACK_USER_MAP pairs kept in order, plus a memberID → GitHub-login
       owner map used by the ambiguity guards below. */ -}}
{{- $pairs := list -}}
{{- $flatSlackOwner := dict -}}
{{- range $p := splitList "," $flatUserMap -}}
{{- $p = trim $p -}}
{{- if $p -}}
{{- $pairs = append $pairs $p -}}
{{- $parts := splitList ":" $p -}}
{{- if and (eq (len $parts) 2) (ne (trim (index $parts 0)) "") (ne (trim (index $parts 1)) "") -}}
{{- $_ := set $flatSlackOwner (trim (index $parts 0)) (trim (index $parts 1)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- /* Slack member IDs mapped within users: (memberID → login), used to catch
       one member ID mapped to two different GitHub logins. */ -}}
{{- $usersSlackOwner := dict -}}
{{- $slackIDs := list -}}
{{- $allowed := $flatAllowed -}}
{{- $admin := $flatAdmin -}}
{{- $seenGh := list -}}
{{- range $i, $u := $users -}}
{{- if not (kindIs "map" $u) -}}
{{ fail (printf "users[%d]: each entry must be a map with a `github` login (e.g. {github: alice, slack: U0123ABC, admin: true}), got %v" $i $u) }}
{{- end -}}
{{- if not (kindIs "string" $u.github) -}}
{{ fail (printf "users[%d]: `github` is required and must be a non-empty GitHub login string (a slack-only entry without `github` is invalid)" $i) }}
{{- end -}}
{{- if eq (trim $u.github) "" -}}
{{ fail (printf "users[%d]: `github` is required and must be a non-empty GitHub login string" $i) }}
{{- end -}}
{{- if hasKey $u "slack" -}}
{{- if or (not (kindIs "string" $u.slack)) (eq (trim $u.slack) "") -}}
{{ fail (printf "users[%d]: `slack` must be a non-empty Slack member-ID string when set" $i) }}
{{- end -}}
{{- end -}}
{{- if and (hasKey $u "admin") (not (kindIs "bool" $u.admin)) -}}
{{ fail (printf "users[%d]: `admin` must be a boolean when set" $i) }}
{{- end -}}
{{- $gh := trim $u.github -}}
{{- /* Reject duplicate logins within users: and ambiguous overlaps with the
       flat fields: one login may live on exactly one surface. */ -}}
{{- if has $gh $seenGh -}}
{{ fail (printf "users[%d]: GitHub login %q appears more than once in users: — list each login exactly once" $i $gh) }}
{{- end -}}
{{- if has $gh $flatAllowed -}}
{{ fail (printf "users[%d]: GitHub login %q is already listed in auth.allowedUsers — keep it on exactly one surface (the unified users: list or the flat allowlist)" $i $gh) }}
{{- end -}}
{{- $wantAdmin := $u.admin | default false -}}
{{- /* Reject ambiguous overlaps with the flat admin surface: a login flagged
       admin:true in users: must not also sit in auth.adminUsers, and one
       listed in auth.adminUsers must not appear here without admin:true. */}}
{{- if has $gh $flatAdmin -}}
{{- if $wantAdmin -}}
{{ fail (printf "users[%d]: GitHub login %q is admin:true in users: and also listed in auth.adminUsers — keep it on exactly one surface" $i $gh) }}
{{- else -}}
{{ fail (printf "users[%d]: GitHub login %q is listed in auth.adminUsers but not flagged admin:true in users: — set admin: true or remove it from users: (the two surfaces must agree)" $i $gh) }}
{{- end -}}
{{- end -}}
{{- if and (hasKey $u "slack") $u.slack -}}
{{- $sid := trim $u.slack -}}
{{- if and (hasKey $usersSlackOwner $sid) (ne (index $usersSlackOwner $sid) $gh) -}}
{{ fail (printf "users[%d]: Slack member ID %q is mapped to two different GitHub logins (%q and %q) — one Slack member ID can map to only one login" $i $sid (index $usersSlackOwner $sid) $gh) }}
{{- end -}}
{{- if and (hasKey $flatSlackOwner $sid) (ne (index $flatSlackOwner $sid) $gh) -}}
{{ fail (printf "users[%d]: Slack member ID %q is mapped to GitHub login %q by notify.slack.userMap and to %q by users: — one Slack member ID can map to only one login (drop the notify.slack.userMap pair or the users: entry)" $i $sid (index $flatSlackOwner $sid) $gh) }}
{{- end -}}
{{- $_ := set $usersSlackOwner $sid $gh -}}
{{- $slackIDs = append $slackIDs $sid -}}
{{- $pairs = append $pairs (printf "%s:%s" $sid $gh) -}}
{{- end -}}
{{- $allowed = append $allowed $gh -}}
{{- $seenGh = append $seenGh $gh -}}
{{- if $wantAdmin -}}
{{- $admin = append $admin $gh -}}
{{- end -}}
{{- end -}}
{{- /* Merge the flat Slack allowlist (split on ",") with users[].slack; identical
       pairs from both surfaces dedupe via uniq. */ -}}
{{- $flatIDs := list -}}
{{- range $s := splitList "," $flatSlackIDs -}}
{{- $s = trim $s -}}
{{- if $s -}}
{{- $flatIDs = append $flatIDs $s -}}
{{- end -}}
{{- end -}}
{{ toJson (dict "allowedUsers" $allowed "adminUsers" $admin "slackAllowedUsers" (join "," (uniq (concat $flatIDs $slackIDs))) "slackUserMap" (join "," (uniq $pairs))) }}
{{- end -}}

{{- define "k8s-agents.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "k8s-agents.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

#!/bin/sh
# Keycloak imports this password only when it creates the realm.
set -eu
password=$(kubectl -n srw get secret srw -o 'jsonpath={.data.KC_REALM_ADMIN_PASSWORD}')
test -n "$password"
printf '%s' "$password" | base64 -d
printf '\n'

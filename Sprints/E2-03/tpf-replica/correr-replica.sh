#!/usr/bin/env bash
#
# correr-replica.sh — arranca UMA réplica voluntária do arquivo distribuído.
#
# Vive dentro de tpf-replica/ e corre sempre a partir daí, porque o
# ReplicaService guarda dados-<id>/ e eventos-<id>.txt no diretório atual.
# Não toca no líder: presume que o hub já está à escuta (ws://localhost:8765).
#
# Uso:
#   ./correr-replica.sh <id> [quota] [token] [extras...]
#
#   id      identificador da réplica: letras, dígitos, '_' e '-', até 32
#           (é o mesmo formato que o hub aceita e grava em replicas.txt)
#   quota   bytes que a réplica aceita guardar; aceita sufixos K e M
#           (por omissão 8388608, ou seja 8 MB)
#   token   valor devolvido por /replica-token, SÓ no primeiro registo deste id.
#           Depois de o id estar em replicas.txt já não é usado: nesse caso
#           passa "" no lugar dele se quiseres indicar extras.
#   extras  argumentos -D... passados tal e qual ao Maven, por exemplo
#           -Dtpf.periodo=1000 -Dtpf.backoffMin=200
#
# Opções:
#   --compilar   força a compilação antes de arrancar
#   --ajuda      mostra esta ajuda
#
# Variáveis de ambiente:
#   TPF_URL      URL do hub (por omissão ws://localhost:8765)
#
# Exemplos:
#   ./correr-replica.sh A 8M TOKEN_DO_DISCORD
#   ./correr-replica.sh B 2M "" -Dtpf.periodo=500
#   TPF_URL=ws://192.168.1.10:8765 ./correr-replica.sh C 4M
#
# Nota: o -Dexec.args do Maven é ignorado se o pom fixar <arguments> na
# configuração do exec-maven-plugin. Nesse caso, remove-os do pom.

set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

TPF_URL="${TPF_URL:-ws://localhost:8765}"
ID_CLASS="target/classes/tpf/ReplicaService.class"

info()  { printf '\033[1;34m·\033[0m %s\n' "$*"; }
ok()    { printf '\033[1;32m✓\033[0m %s\n' "$*"; }
aviso() { printf '\033[1;33m!\033[0m %s\n' "$*" >&2; }
erro()  { printf '\033[1;31m✗\033[0m %s\n' "$*" >&2; }

ajuda() { sed -n '2,42p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; }

# "8M" -> 8388608 ; "512K" -> 524288 ; "1000" -> 1000. Falha se não for número.
quota_em_bytes() {
  local v="$1" num
  case "$v" in
    *[Kk])
      num="${v%[Kk]}"
      case "$num" in ''|*[!0-9]*) return 1 ;; esac
      echo $(( num * 1024 ))
      ;;
    *[Mm])
      num="${v%[Mm]}"
      case "$num" in ''|*[!0-9]*) return 1 ;; esac
      echo $(( num * 1048576 ))
      ;;
    *)
      case "$v" in ''|*[!0-9]*) return 1 ;; esac
      echo "$v"
      ;;
  esac
}

num_humano() {
  local b="$1"
  if [ "$b" -ge 1048576 ]; then
    printf '%s MB' "$(( b / 1048576 ))"
  elif [ "$b" -ge 1024 ]; then
    printf '%s KB' "$(( b / 1024 ))"
  else
    printf '%s B' "$b"
  fi
}

# Aviso suave: sem hub a réplica não morre, religa com backoff 1 s -> 30 s.
avisar_se_hub_fechado() {
  local porto="${TPF_URL##*:}"
  case "$porto" in ''|*[!0-9]*) return 0 ;; esac
  if (exec 3<>"/dev/tcp/127.0.0.1/$porto") 2>/dev/null; then
    return 0
  fi
  aviso "o hub não responde em $TPF_URL (porto $porto)"
  aviso "a réplica vai tentar religar com backoff; confirma que o líder está a correr"
}

# ----------------------------------------------------------------------
# Argumentos
# ----------------------------------------------------------------------

COMPILAR=0
if [ "${1:-}" = "--ajuda" ] || [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
  ajuda
  exit 0
fi
if [ "${1:-}" = "--compilar" ]; then
  COMPILAR=1
  shift
fi

ID="${1:-}"
if [ -z "$ID" ]; then
  erro "falta o id da réplica."
  printf '\n'
  ajuda
  exit 2
fi
QUOTA="${2:-8388608}"
TOKEN="${3:-}"

if [ $# -ge 3 ]; then
  shift 3
else
  shift $#
fi
EXTRAS=("$@")

if ! [[ "$ID" =~ ^[A-Za-z0-9_-]{1,32}$ ]]; then
  erro "id inválido: \"$ID\" (letras, dígitos, '_' e '-', até 32 caracteres)"
  exit 2
fi

if ! BYTES="$(quota_em_bytes "$QUOTA")"; then
  erro "quota inválida: \"$QUOTA\" (usa bytes, ou sufixos K/M: 8M, 512K)"
  exit 2
fi

case "$TOKEN" in
  '') ;;
  *[!A-Za-z0-9_-]*)
    aviso "o token tem caracteres fora de [A-Za-z0-9_-]; confirma que copiaste só o valor"
    ;;
esac

if [ ! -f pom.xml ]; then
  erro "não encontrei pom.xml — este script tem de viver dentro de tpf-replica/."
  exit 2
fi
if ! command -v mvn >/dev/null 2>&1; then
  erro "mvn não está no PATH."
  exit 2
fi

# ----------------------------------------------------------------------
# Estado deste id: primeiro registo ou já registado?
# ----------------------------------------------------------------------

if [ -d "dados-$ID" ]; then
  ESTADO_CHAVES="existentes (carregadas de dados-$ID/)"
  if [ -n "$TOKEN" ]; then
    aviso "passaste um token mas as chaves de $ID já existem;"
    aviso "o hub só o usa se o id ainda não estiver em replicas.txt."
  fi
else
  ESTADO_CHAVES="novas (vão ser criadas em dados-$ID/)"
  if [ -z "$TOKEN" ]; then
    erro "primeiro registo de $ID sem token: o hub recusa o OLA (1008) e a réplica"
    erro "ficaria em ciclo RELIGAR. Pede /replica-token no Discord e repete:"
    erro "  ./correr-replica.sh $ID $QUOTA <token>"
    exit 2
  fi
fi

# ----------------------------------------------------------------------
# Compilação (só se faltar target/classes ou se pedires --compilar)
# ----------------------------------------------------------------------

if [ "$COMPILAR" = 1 ] || [ ! -f "$ID_CLASS" ]; then
  info "a compilar tpf-replica..."
  mvn -q -DskipTests compile
  ok "compilação concluída"
  if [ ! -f "$ID_CLASS" ]; then
    erro "compilei mas $ID_CLASS continua a faltar."
    erro "confirma que o mainClass do exec-maven-plugin é tpf.ReplicaService."
    exit 2
  fi
fi

avisar_se_hub_fechado

# ----------------------------------------------------------------------
# Arranque
# ----------------------------------------------------------------------

printf '\n'
printf '  %-9s %s\n' "réplica" "$ID"
printf '  %-9s %s\n' "hub"     "$TPF_URL"
printf '  %-9s %s (%s bytes)\n' "quota" "$BYTES" "$(num_humano "$BYTES")"
if [ -n "$TOKEN" ]; then
  printf '  %-9s presente (%s caracteres) · só no primeiro registo\n' "token" "${#TOKEN}"
else
  printf '  %-9s ausente · já registada, autentica com OLA;%s\n' "token" "$ID"
fi
printf '  %-9s %s\n' "chaves"  "$ESTADO_CHAVES"
printf '  %-9s dados-%s/ e eventos-%s.txt\n' "ficheiros" "$ID" "$ID"
if [ ${#EXTRAS[@]} -gt 0 ]; then
  printf '  %-9s %s\n' "extras" "${EXTRAS[*]}"
fi
printf '\n'

ARGUMENTOS="$ID $TPF_URL $BYTES"
if [ -n "$TOKEN" ]; then
  ARGUMENTOS="$ARGUMENTOS $TOKEN"
fi

ok "a arrancar (Ctrl-C encerra; o hook de shutdown fecha o diário de eventos)"
info "acompanha o registo com: tail -f eventos-$ID.txt  (e /estado no Discord)"
printf '\n'

exec mvn -q exec:java \
  -Dexec.mainClass=tpf.ReplicaService \
  -Dexec.args="$ARGUMENTOS" \
  ${EXTRAS[@]+"${EXTRAS[@]}"}

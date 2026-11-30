#!/usr/bin/env bash
#
# correr-sprint.sh — E2-03: arranca, a partir da raiz do sprint, o líder
# (LeaderBot + PubSubHub no mesmo processo) e N réplicas voluntárias.
#
# Layout esperado:
#   <raiz>/tpf-lider      projeto do líder   (JDA + Java-WebSocket)
#   <raiz>/tpf-replica    projeto da réplica (só JDK)
#   <raiz>/execucao/      criado por este script — TODO o estado em execução:
#                           lider/master.key
#                           lider/dados-lider/   registos.log, eventos-lider.txt,
#                                                catalogo.txt, replicas.txt, selados/
#                           <id>/dados-<id>/     <chunkId>.bin e <chunkId>.hdr
#                           <id>/eventos-<id>.txt
#                           log/<processo>.log
#
# Porque é que o estado fica em execucao/ e não dentro dos projetos:
#  - os dois projetos são Maven independentes e um `mvn clean` nunca deve poder
#    apagar a master.key (perdê-la torna os chunks indecifráveis);
#  - `--limpar` apaga tudo de uma vez, sem tocar no código.
#
# Uso:
#   ./correr-sprint.sh [N]         líder + N réplicas (por omissão 3)
#   ./correr-sprint.sh --so-lider
#   ./correr-sprint.sh --so-replicas
#   ./correr-sprint.sh --seguir    arranca e mostra os logs em direto
#   ./correr-sprint.sh --limpar    apaga execucao/ e começa do zero (pede confirmação)
#   ./correr-sprint.sh --ajuda
#
# Exemplos:
#   ./correr-sprint.sh 4
#   REPLICAS="A:8M:TOKEN1 B:2M:TOKEN2 C:4M:TOKEN3" ./correr-sprint.sh
#   TPF_PORTO=9000 TPF_CHUNK_MAX=65536 ./correr-sprint.sh
#
# Variáveis de ambiente:
#   TPF_GUILD      id do servidor Discord (por omissão, o do sprint anterior)
#   TPF_PORTO      porto do hub (8765)
#   TPF_URL        URL do hub vista pelas réplicas (ws://localhost:<porto>)
#   TPF_CHUNK_MAX  bytes em claro que provocam selagem (4096 => vários chunks por /rajada)
#   DISCORD_TOKEN  token do bot; alternativa: tpf-lider/discord.token
#   REPLICAS       "id[:quota[:token]] ..." separadas por espaços; tem prioridade
#                  sobre N. A quota aceita sufixos K/M (ex.: 8M = 8388608 bytes).
#                  O token só é necessário no PRIMEIRO registo de cada id.

set -euo pipefail

# ----------------------------------------------------------------------
# Constantes
# ----------------------------------------------------------------------

RAIZ="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
LIDER="$RAIZ/tpf-lider"
REPLICA="$RAIZ/tpf-replica"
EXEC="$RAIZ/execucao"
LOG="$EXEC/log"

TPF_GUILD="${TPF_GUILD:-1550233395143901226}"
TPF_PORTO="${TPF_PORTO:-8765}"
TPF_URL="${TPF_URL:-ws://localhost:$TPF_PORTO}"
# 4096 (e não os 64 KiB por omissão) para que /rajada produza VÁRIOS chunks e,
# com eles, várias colocações: é o que torna as experiências observáveis.
TPF_CHUNK_MAX="${TPF_CHUNK_MAX:-4096}"

N_REPLICAS=3
SO_LIDER=0
SO_REPLICAS=0
SEGUIR=0
LIMPAR=0

PIDS=()          # todos os processos filhos (para o SIGTERM final)
PIDS_REP=()      # só as réplicas, pela ordem de IDS/QUOTAS/PASTAS
IDS=()
QUOTAS=()
PASTAS=()
LIDER_PID=""
ARRANCOU_LIDER=0

# ----------------------------------------------------------------------
# Saída
# ----------------------------------------------------------------------

info()  { printf '\033[1;34m·\033[0m %s\n' "$*"; }
ok()    { printf '\033[1;32m✓\033[0m %s\n' "$*"; }
aviso() { printf '\033[1;33m!\033[0m %s\n' "$*" >&2; }
erro()  { printf '\033[1;31m✗\033[0m %s\n' "$*" >&2; }

ajuda() {
  sed -n '2,52p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

# ----------------------------------------------------------------------
# Auxiliares
# ----------------------------------------------------------------------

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

# Espera que o hub aceite ligações TCP (sonda por /dev/tcp, sem dependências).
esperar_porto() {
  local i
  for i in $(seq 1 60); do
    if (exec 3<>"/dev/tcp/127.0.0.1/$TPF_PORTO") 2>/dev/null; then
      return 0
    fi
    if [ "$ARRANCOU_LIDER" = 1 ] && ! kill -0 "$LIDER_PID" 2>/dev/null; then
      return 1
    fi
    sleep 0.5
  done
  return 1
}

terminar() {
  trap - INT TERM EXIT
  printf '\n'
  info "a encerrar (SIGTERM: o líder sela o chunk aberto e fecha o hub; a réplica fecha o diário)"
  local p
  for p in ${PIDS[@]+"${PIDS[@]}"}; do
    kill "$p" 2>/dev/null || true
  done
  for p in ${PIDS[@]+"${PIDS[@]}"}; do
    wait "$p" 2>/dev/null || true
  done
  ok "encerrado. Estado e logs em $EXEC"
}

# Se o líder morrer, não faz sentido deixar réplicas a religar para sempre.
vigiar() {
  while :; do
    sleep 2
    if [ "$ARRANCOU_LIDER" = 1 ] && ! kill -0 "$LIDER_PID" 2>/dev/null; then
      aviso "o líder terminou (pid $LIDER_PID) — a encerrar as réplicas. Ver $LOG/lider.log"
      return 1
    fi
  done
}

# ----------------------------------------------------------------------
# Verificações, compilação e arranque
# ----------------------------------------------------------------------

verificar_estrutura() {
  if ! command -v mvn >/dev/null 2>&1; then
    erro "mvn não está no PATH."
    exit 2
  fi

  local falta=0
  if [ ! -f "$LIDER/pom.xml" ]; then
    erro "não encontrei $LIDER/pom.xml"
    falta=1
  fi
  if [ ! -f "$REPLICA/pom.xml" ]; then
    erro "não encontrei $REPLICA/pom.xml"
    falta=1
  fi
  if [ "$falta" = 1 ]; then
    erro "corre este script na raiz do sprint, ao lado de tpf-lider/ e tpf-replica/."
    exit 2
  fi

  if [ "$SO_REPLICAS" = 0 ]; then
    if [ -z "${DISCORD_TOKEN:-}" ] && [ ! -r "$LIDER/discord.token" ]; then
      erro "falta o token do bot: define DISCORD_TOKEN ou cria $LIDER/discord.token"
      exit 2
    fi
  fi

  if [ -d "$LIDER/dados-lider" ]; then
    aviso "há dados do sprint anterior em tpf-lider/dados-lider — este script usa $EXEC/lider"
  fi
  if [ -n "$(ls -A "$EXEC" 2>/dev/null || true)" ] && [ "$LIMPAR" = 0 ]; then
    info "a reutilizar o estado existente em $EXEC (usa --limpar para começar do zero)"
  fi
}

# Compila os dois projetos UMA vez, antes de arrancar processos: assim os
# `exec:java` em paralelo nunca escrevem em target/ ao mesmo tempo.
compilar() {
  info "a compilar tpf-lider e tpf-replica..."
  mvn -q -f "$LIDER/pom.xml"   -DskipTests compile
  mvn -q -f "$REPLICA/pom.xml" -DskipTests compile
  ok "compilação concluída"
}

arrancar_lider() {
  mkdir -p "$EXEC/lider"
  local extra=()
  if [ -r "$LIDER/discord.token" ]; then
    extra+=("-Dtpf.tokenFile=$LIDER/discord.token")
  fi

  # Caminhos absolutos: onde o Maven é invocado não influencia os dados.
  (
    cd "$EXEC/lider"
    exec mvn -q -f "$LIDER/pom.xml" exec:java \
      -Dexec.mainClass=tpf.LeaderBot \
      -Dtpf.guild="$TPF_GUILD" \
      -Dtpf.porto="$TPF_PORTO" \
      -Dtpf.chunkMax="$TPF_CHUNK_MAX" \
      -Dtpf.pasta="$EXEC/lider/dados-lider" \
      -Dtpf.masterKey="$EXEC/lider/master.key" \
      ${extra[@]+"${extra[@]}"}
  ) >"$LOG/lider.log" 2>&1 &

  LIDER_PID="$!"
  ARRANCOU_LIDER=1
  PIDS+=("$LIDER_PID")
  ok "líder a arrancar (pid $LIDER_PID) · hub ws://localhost:$TPF_PORTO · log $LOG/lider.log"
}

# $1 = "id[:quota[:token]]"
arrancar_replica() {
  local espec="$1"
  local id="${espec%%:*}"
  local resto="" quota="" token="" bytes="" dir="" args=""

  if [ "$id" != "$espec" ]; then
    resto="${espec#*:}"
  fi
  quota="${resto%%:*}"
  if [ "$resto" != "$quota" ]; then
    token="${resto#*:}"
  fi
  if [ -z "$quota" ]; then
    quota="8388608"
  fi

  if ! [[ "$id" =~ ^[A-Za-z0-9_-]{1,32}$ ]]; then
    erro "id de réplica inválido: \"$id\" (letras, dígitos, '_' e '-', até 32)"
    return 1
  fi
  if ! bytes="$(quota_em_bytes "$quota")"; then
    erro "quota inválida para a réplica $id: \"$quota\" (bytes, ou 8M / 512K)"
    return 1
  fi

  dir="$EXEC/$id"
  mkdir -p "$dir"

  args="$id $TPF_URL $bytes"
  if [ -n "$token" ]; then
    args="$args $token"
  fi

  # A réplica usa caminhos relativos (dados-<id>/, eventos-<id>.txt): cada uma
  # corre no seu próprio diretório, como se fosse outra máquina.
  (
    cd "$dir"
    exec mvn -q -f "$REPLICA/pom.xml" exec:java \
      -Dexec.mainClass=tpf.ReplicaService \
      -Dexec.args="$args"
  ) >"$LOG/$id.log" 2>&1 &

  PIDS+=("$!")
  PIDS_REP+=("$!")
  IDS+=("$id")
  QUOTAS+=("$bytes")
  PASTAS+=("$dir")
  ok "réplica $id a arrancar (pid $!) · quota $bytes B · $dir"
}

resumo() {
  local i
  printf '\n'
  printf '  %-6s %-9s %-7s %s\n' "RÉPLICA" "QUOTA" "PID" "PASTA"
  if [ ${#IDS[@]} -eq 0 ]; then
    printf '  (nenhuma réplica arrancada)\n'
  else
    for i in "${!IDS[@]}"; do
      printf '  %-6s %-9s %-7s %s\n' "${IDS[$i]}" "$(num_humano "${QUOTAS[$i]}")" \
        "${PIDS_REP[$i]}" "${PASTAS[$i]}"
    done
  fi
  printf '\n'
  cat <<FIM
No Discord, no canal #arquivo:
  /replica-token            token de uso único (resposta efémera) para o 1.º registo
  /estado                   VIVA/SUSPEITA/MORTA, ocupação (usados/quota) e catálogo
  /rajada 50 0              injeta registos pelo caminho normal (LSN + fsync + chunk)
  /replica-remover <id>     revoga a chave, desliga a réplica e exclui-a da colocação

Ficheiros para as experiências:
  $EXEC/lider/dados-lider/catalogo.txt       chunkId;lsnDe;lsnAte;tamanho;réplicas;estado
  $EXEC/lider/dados-lider/replicas.txt       id;chavePublicaB64
  $EXEC/lider/dados-lider/eventos-lider.txt  STORE/ACK/ACK-REJEITADO/DURAVEL/RONDA/ESTADO
  $EXEC/<id>/eventos-<id>.txt                LIGADO/DESLIGADO/RELIGAR/STORE/QUOTA/ERRO
  $EXEC/log/*.log                            stdout/stderr de cada processo

Conferir o endereçamento por conteúdo (experiência 4: o nome é o SHA-256 do .bin):
  find $EXEC -name '*.bin' | while read -r f; do
    h=\$(sha256sum "\$f" | cut -d' ' -f1)
    b=\$(basename "\$f" .bin)
    [ "\$h" = "\$b" ] && echo "ok   \$b" || echo "ERRO \$b"
  done

Matar uma réplica e ver VIVA -> SUSPEITA -> MORTA (experiência 2):
  kill <pid da tabela acima>

Se um id ainda não está em replicas.txt, o arranque seguinte precisa do token:
  REPLICAS="A:8M:<token> B:4M:<token> C:2M:<token>" ./correr-sprint.sh
Depois do primeiro registo o token deixa de ser usado (OLA;<id> + desafio-resposta).
FIM
}

limpar_execucao() {
  local alvos=("$EXEC")
  if [ -e "$LIDER/dados-lider" ]; then      alvos+=("$LIDER/dados-lider"); fi
  if [ -e "$LIDER/master.key" ]; then       alvos+=("$LIDER/master.key"); fi
  if [ -e "$LIDER/eventos-lider.txt" ]; then alvos+=("$LIDER/eventos-lider.txt"); fi

  erro "Isto APAGA o estado do arquivo:"
  local a
  for a in "${alvos[@]}"; do
    printf '     %s\n' "$a" >&2
  done
  printf '   Inclui a master.key: os chunks existentes ficam indecifráveis.\n' >&2
  printf 'Escreve "apagar" para confirmar: ' >&2
  local resposta=""
  read -r resposta || true
  if [ "$resposta" != "apagar" ]; then
    info "cancelado; nada foi apagado"
    exit 1
  fi
  for a in "${alvos[@]}"; do
    rm -rf -- "$a"
  done
  ok "estado apagado; o próximo arranque cria uma master.key nova"
}

# ----------------------------------------------------------------------
# Programa
# ----------------------------------------------------------------------

while [ $# -gt 0 ]; do
  case "$1" in
    --so-lider)        SO_LIDER=1 ;;
    --so-replicas)     SO_REPLICAS=1 ;;
    --seguir|-f)       SEGUIR=1 ;;
    --limpar)          LIMPAR=1 ;;
    --ajuda|-h|--help) ajuda; exit 0 ;;
    '')                ;;
    *[!0-9]*)          erro "argumento desconhecido: $1 (ver --ajuda)"; exit 2 ;;
    *)                 N_REPLICAS="$1" ;;
  esac
  shift
done

verificar_estrutura

if [ "$LIMPAR" = 1 ]; then
  limpar_execucao
fi

mkdir -p "$LOG"

if [ -n "${REPLICAS:-}" ]; then
  # shellcheck disable=SC2206
  LISTA_REPLICAS=(${REPLICAS})
elif [ "$SO_LIDER" = 0 ]; then
  LISTA_REPLICAS=()
  NOMES=(A B C D E F G H)
  QUOTAS_DEF=(8388608 4194304 2097152 6291456 8388608 4194304 2097152 6291456)
  i=0
  while [ "$i" -lt "$N_REPLICAS" ] && [ "$i" -lt "${#NOMES[@]}" ]; do
    LISTA_REPLICAS+=("${NOMES[$i]}:${QUOTAS_DEF[$i]}")
    i=$((i + 1))
  done
else
  LISTA_REPLICAS=()
fi

compilar

trap terminar INT TERM EXIT

if [ "$SO_REPLICAS" = 0 ]; then
  arrancar_lider
  info "à espera que o hub abra o porto $TPF_PORTO..."
  if esperar_porto; then
    ok "hub à escuta em ws://localhost:$TPF_PORTO"
  else
    erro "o hub não abriu o porto $TPF_PORTO — ver $LOG/lider.log"
    exit 1
  fi
else
  info "--so-replicas: sem líder local; as réplicas religam com backoff até o hub aparecer"
fi

for espec in ${LISTA_REPLICAS[@]+"${LISTA_REPLICAS[@]}"}; do
  arrancar_replica "$espec" || aviso "réplica \"$espec\" ignorada"
  sleep 0.3
done

if [ ${#IDS[@]} -eq 0 ] && [ "$ARRANCOU_LIDER" = 0 ]; then
  erro "não arrancou nada (usa N, REPLICAS ou --so-lider)"
  exit 2
fi

resumo

if [ "$SEGUIR" = 1 ]; then
  info "a mostrar os logs (Ctrl-C encerra tudo)"
  tail -n +1 -f "$LOG"/*.log &
  PIDS+=("$!")
else
  info "processos a correr; Ctrl-C encerra tudo (--seguir mostra os logs)"
fi

vigiar || true

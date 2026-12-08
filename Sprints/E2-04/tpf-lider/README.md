# tpf-lider · Sprints E2-02, E2-03 e E2-04

Bot Discord (JDA) que implementa o **líder do arquivo distribuído** do TPF: registos com
LSN e `fsync`, chunks cifrados, replicação em réplicas voluntárias com `ACK`, manutenção
automática da replicação e recuperação a partir das réplicas.

## 1. Visão geral e âmbito

O líder é, ao mesmo tempo:

- **bot Discord**: recebe `/registar` e as mensagens de `#arquivo`, e os comandos
  administrativos;
- **dono do log durável** `registos.log`, que é a fonte de verdade;
- **dono da `master.key`**, a raiz de confiança que cifra os chunks;
- **hub de publish/subscribe** em WebSocket, onde as réplicas se autenticam;
- **coordenador de colocação e durabilidade**: escolhe onde cada chunk fica, valida
  `ACK` e mantém R cópias ao longo do tempo;
- **ponto único de recuperação**: reconstrói o arquivo quando o seu disco se perde.

Caminho de um registo, com **duas fases de semântica diferente**:

| Fase | O que faz | Se falhar |
| --- | --- | --- |
| 1 — log | atribui o LSN seguinte e acrescenta a linha a `registos.log` com `force(true)` | `IOException` ao chamador: **nada foi gravado**, repetir é seguro |
| 2 — chunk | entra no chunk aberto, que pode selar, cifrar e colocar | o registo **continua durável**; a resposta é sucesso e a falha fica em `ERRO` |

É esta separação que impede duplicados: o utilizador nunca é convidado a repetir um registo
que já está no log.

Implementado por sprint:

- **E2-02** — LSN, log durável com `fsync`, recuperação e reparação do log com intenção,
  fail-stop, chunk aberto com padding, cifra AES-256-GCM por chunk, `selados/`.
- **E2-03** — `PubSubHub` com autenticação Ed25519 e token de uso único, heartbeats e
  estados `VIVA`/`SUSPEITA`/`MORTA`, `Placement` por *rendezvous hashing* ponderado,
  `Catalog`, escrita replicada com `STORE`/`ACK` e rondas, `/replica-token`,
  `/replica-remover`, `/estado`.
- **E2-04** — `Reconciler` (reparar cópias, remover excesso, desafios de posse, manifesto
  cifrado e versionado), `/recuperar <de> <ate>`, `recuperarTudo()` só com `master.key` e
  `replicas.txt`, `/config r <n>` em execução e a ferramenta `ArquivoCheck`.

Fora do âmbito de todo o trabalho: eleição ou replicação do líder, códigos de apagamento,
rotação da `master.key`, comunicação entre réplicas, deduplicação e uso de sistemas de
armazenamento distribuído existentes.

Requisitos: **Java 17 ou superior** e **Maven**.

## 2. Configurar o Discord (uma vez)

1. Em <https://discord.com/developers/applications>, crie a aplicação (**New Application**) e
   abra o separador **Bot**.
2. Em **Privileged Gateway Intents**, ative **Message Content Intent** e guarde.
3. Carregue em **Reset Token** e copie o token. **Não o ponha no código nem no repositório.**
4. Crie o servidor de teste, o canal `#arquivo` e o papel `admin-arquivo`. Atribua o papel
   aos membros do grupo.
5. Convide o bot, substituindo `<APPLICATION_ID>`:

   ```
   https://discord.com/oauth2/authorize?client_id=<APPLICATION_ID>&scope=bot%20applications.commands&permissions=68608
   ```

   `68608` corresponde a **View Channels**, **Send Messages** e **Read Message History**
   (necessária para responder às mensagens de `#arquivo`).
6. Ative o **Modo de programador** em *Definições do utilizador → Avançado*, clique com o
   botão direito no servidor e escolha **Copiar ID do servidor**.

O líder recusa arrancar se o bot não pertencer ao servidor indicado.

## 3. Token e `master.key`

Token do bot, por uma destas vias:

- **Variável de ambiente** (recomendado):

  ```bash
  export DISCORD_TOKEN='o-token-do-bot'
  ```

- **Ficheiro** `discord.token` na pasta onde arranca o líder (está no `.gitignore`). Para
  outro caminho: `-Dtpf.tokenFile=<caminho>`.

A `master.key` é criada no primeiro arranque (em `master.key`, ou em `-Dtpf.masterKey`) com
32 bytes de `SecureRandom` e permissões `rw-------`. Se existir com tamanho diferente de 32
bytes, o líder **aborta e não altera o ficheiro**.

**A chave nunca é regenerada por cima de dados existentes.** Se existirem
`registos.log`, `eventos-lider.txt`, `selados/`, `catalogo.txt`, `replicas.txt`,
`manifesto.versao` ou `desafios.txt` e faltar a `master.key`, o líder **recusa arrancar**:
uma chave nova cifraria os chunks seguintes com outra chave e tornaria os anteriores
indecifráveis, deixando o arquivo a parecer íntegro e a não o ser. As saídas são repor a
chave de uma cópia de segurança ou assumir a rotura com `-Dtpf.novaChave=true`. A
verificação corre **antes** de se tocar na chave.

## 4. Arrancar o líder

```bash
cd tpf-lider
mvn -q compile exec:java -Dtpf.guild=<ID_DO_SERVIDOR>
```

Ou com jar:

```bash
mvn -q package
java -Dtpf.guild=<ID_DO_SERVIDOR> -jar target/tpf-lider-1.0.jar
```

O id do servidor também pode vir de `TPF_GUILD_ID`.

Ordem de arranque (fail-fast em cada passo):

1. verificação de dados sem chave e carregamento/criação da `master.key`;
2. `Eventos` e `LogRegistos.abrir` (valida o diário, a intenção e o log; repara a cauda);
3. `Catalog.carregar`;
4. `PubSubHub.start()` no porto `tpf.porto` (aborta se o porto estiver ocupado);
5. monitor de estados, **recuperação total** se `catalogo.txt` não existir e
   `replicas.txt` existir, e arranque do reconciliador;
6. ligação ao Discord e registo dos 7 comandos.

Na consola, e em `dados-lider/eventos-lider.txt`, aparecem `ARRANQUE`, `REPARACAO` (só se
havia cauda parcial), `REGISTO`, `SELADO`, `RONDA`, `STORE`, `ACK`, `ACK-REJEITADO`,
`DURAVEL`, `SUBREPLICADO`, `ESTADO`, `REPARACAO`, `EXCESSO`, `REMOVIDO`, `POSSE_FALHOU`,
`REGRESSO`, `MANIFESTO`, `RECUPERADO`, `INTEGRIDADE` e `COMANDOS`.

### 4.1. Propriedades do sistema

| Propriedade | Omissão | Significado |
| --- | --- | --- |
| `tpf.guild` | `TPF_GUILD_ID` | id do servidor Discord |
| `tpf.tokenFile` | `discord.token` | ficheiro com o token |
| `tpf.masterKey` | `master.key` | caminho da chave mestra |
| `tpf.pasta` | `dados-lider` | pasta de dados do líder |
| `tpf.novaChave` | `false` | aceita criar uma chave nova mesmo existindo dados |
| `tpf.chunkMax` | `65536` | `CHUNK_MAX_BYTES`: limite em claro que provoca a selagem |
| `tpf.pad` | `4096` | `PAD_BYTES`: múltiplo do padding |
| `tpf.selagem` | `5000` | `SELAGEM_MS`: tempo máximo de chunk aberto |
| `tpf.porto` | `8765` | porto do hub WebSocket |
| `tpf.periodo` | `2000` | `PERIODO_HB_MS`: intervalo de heartbeat |
| `tpf.suspeita` | `6000` | `SUSPEITA_MS`: silêncio para `VIVA → SUSPEITA` |
| `tpf.morta` | `10000` | `MORTA_MS`: silêncio para `→ MORTA` |
| `tpf.tokenValidade` | `600000` | validade de um token de registo (10 min) |
| `tpf.r` | `3` | `R`: fator de replicação (alterável em execução com `/config r`) |
| `tpf.w` | `2` | `W_MIN`: mínimo absoluto de `ACK` para `DURAVEL` |
| `tpf.ackTimeout` | `4000` | prazo de uma ronda de `STORE`/`FETCH`/`POSSE?` |
| `tpf.maxRondas` | `3` | rondas de colocação por chunk (a primeira conta) |
| `tpf.margem` | `65536` | folga exigida em cada réplica |
| `tpf.alfa` | `1.0` | expoente da ponderação pelo espaço livre |
| `tpf.backoffMin` / `tpf.backoffMax` | `1000` / `30000` | backoff da réplica |
| `tpf.reconciliacao` | `5000` | `RECONCILIACAO_MS`: período do reconciliador |
| `tpf.manifesto` | `30000` | `MANIFESTO_MS`: publicação do manifesto por tempo (§10.6) |
| `tpf.esperaManifesto` | `10000` | janela de recolha de manifestos na recuperação total |
| `tpf.reparacoes` | `20` | `REPARACOES_POR_RONDA` |

`DESAFIOS_POR_CHUNK` (8) e `DESAFIO_BYTES` (1024) são fixos pelo enunciado.

```bash
java -Dtpf.guild=123456789012345678 -Dtpf.masterKey=master.key -Dtpf.pasta=. \
     -Dtpf.chunkMax=65536 -Dtpf.pad=4096 -Dtpf.selagem=5000 \
     -Dtpf.porto=8765 -Dtpf.periodo=2000 -Dtpf.suspeita=6000 -Dtpf.morta=10000 \
     -Dtpf.tokenValidade=600000 -Dtpf.r=3 -Dtpf.w=2 -Dtpf.ackTimeout=4000 \
     -Dtpf.maxRondas=3 -Dtpf.margem=65536 -Dtpf.alfa=1.0 \
     -Dtpf.reconciliacao=5000 -Dtpf.manifesto=30000 -Dtpf.esperaManifesto=10000 \
     -Dtpf.reparacoes=20 -jar target/tpf-lider-1.0.jar
```

## 5. Ficheiros da pasta do líder

```
master.key              # 32 bytes, rw------- (fora de dados-lider por omissão)

dados-lider/
├── registos.log        # diário de registos: fonte de verdade (§6)
├── eventos-lider.txt   # diário de eventos
├── reparacao.intent    # só existe DURANTE uma reparação do log (§6.3)
├── selados/            # chunks: <chunkId>.bin + <chunkId>.hdr (§7)
├── catalogo.txt        # onde está cada chunk (§8.1)
├── replicas.txt        # réplicas registadas: id;chavePublicaB64 (§8.2)
├── manifesto.versao    # inteiro crescente da versão do manifesto (§10.6)
└── desafios.txt        # desafios de posse por usar (§10.3)
```

Todos os caminhos são relativos à pasta onde o líder arranca; `-Dtpf.pasta=.` põe os dados
na raiz do projeto.

## 6. `registos.log`: formato, recuperação e fail-stop

### 6.1. Formato

Uma linha por registo, UTF-8, terminada por `\n`:

```
lsn;instante;autor;canal;texto-em-Base64\n
```

| Campo | Exemplo | Notas |
| --- | --- | --- |
| `lsn` | `42` | inteiro ≥ 1, sequencial desde 1, sem repetições nem saltos |
| `instante` | `2025-01-31T14:03:11.482Z` | ISO-8601 UTC (`Instant.toString()`) |
| `autor` | `ana` | nome no Discord, sanitizado na escrita |
| `canal` | `arquivo` | canal de origem |
| `texto` | `b2zDoSB0dWRvIGJlbQ==` | texto original em Base64 |

Regras:

- O `\n` final é o **marcador de commit** da linha: só conta como registo a linha
  terminada.
- O **texto** nunca é sanitizado (vai em Base64), logo `;` e mudanças de linha não quebram
  o formato e o que se lê de volta é exatamente o que foi escrito.
- `autor` e `canal` **são** sanitizados (`;`, CR, LF e caracteres de controlo passam a
  `_`), para que um nome de utilizador com `;` não produza uma linha com 6 campos — o
  escritor nunca pode corromper o próprio log.
- Cada linha é escrita numa só `write()` e seguida de `force(true)` **antes** da resposta,
  dentro de um método `synchronized`.

### 6.2. Regra de recuperação no arranque

Assunção documentada: o append local tem **semântica de prefixo** — o que está em disco é
sempre um prefixo do que foi escrito. Como só se responde depois do `force(true)`, um
crash só pode deixar lixo **na cauda**.

| Situação | Interpretação | Ação |
| --- | --- | --- |
| cauda **sem** `\n` | escrita parcial interrompida | reparação com intenção: truncar até ao último `\n`, `force(true)`, evento `REPARACAO` |
| linha **com** `\n` mas inválida | corrupção (alteração externa, bit-rot) | **abortar** o arranque, sem alterar o ficheiro |
| linha inválida fora da cauda | corrupção | **abortar** |
| LSN fora de sequência | registo perdido ou duplicado | **abortar** |

Uma linha só é aceite com **três** condições: estrutura (5 campos, `lsn` ≥ 1, instante
parseável, Base64 estrito) **+** terminador `\n` **+** continuidade do LSN.

Justificações:

- **Uma linha terminada mas inválida não se trunca.** Se o `\n` chegou ao disco, tudo o que
  está antes também chegou: não é escrita parcial, e pode corresponder a um LSN **já
  confirmado**. Truncar em silêncio criaria um salto (perda de registo confirmado) e
  convidaria à reutilização do LSN.
- **Não se tenta "validar a cauda".** Um prefixo pode analisar bem sem ser o registo
  original: `QUJD` truncado para `QUJ` descodifica sem erro e o LSN está certo. Aceitar "a
  cauda que analisa bem" **inventaria** um registo com conteúdo errado, durável e numerado.
  Só o terminador é critério fiável.
- **A cauda truncada é segura de descartar.** Se não há `\n`, o `force` não concluiu, logo o
  LSN nunca foi respondido. A numeração retoma em `último + 1`, sem repetição nem salto, e
  o evento `REPARACAO` regista quantos bytes foram descartados.

Matriz do Base64 na cauda (fixada por testes):

| Terminador | Base64 | Classificação | Ação |
| --- | --- | --- | --- |
| não | inválido | escrita parcial | **truncar** |
| não | válido por coincidência | escrita parcial (só o terminador decide) | **truncar** |
| sim | inválido | linha commitada ilegível → corrupção | **abortar** |
| sim | válido | registo normal | aceitar |

Resumo: **o critério não é o Base64, é o `\n`.**

### 6.3. Reparação com intenção durável (`reparacao.intent`)

Truncar a cauda envolve cortar bytes **e** deixar evidência. Um crash entre as duas coisas
deixaria o log reparado sem evento, ou o evento duplicado. A reparação é por isso
**antecipadamente registada** num ficheiro de intenção que descreve o comprimento final, o
conteúdo até lá e quantos bytes serão descartados:

```
tpf-reparacao-v1
intentId=6f1c3a9e-0b52-4f77-9e0e-2b1f3f1d8c44
fimValido=118
descartados=37
ultimoLsn=1
prefixoSha256=9c1f0a3d5b7e28a4c6d0f213a8b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6
```

| Campo | Obrigatório | Significado |
| --- | --- | --- |
| `intentId` | sim | identificador único; aparece no evento como `intent=<id>` |
| `fimValido` | sim | tamanho final de `registos.log` |
| `descartados` | sim | bytes de cauda a descartar |
| `ultimoLsn` | sim | último LSN válido antes da reparação |
| `prefixoSha256` | não | SHA-256 dos bytes `[0, fimValido)` |

Sequência: (1) gravar a intenção com `force(true)` e `fsync` ao diretório; (2) **validar** o
log contra ela (P1–P7); (3) truncar; (4) emitir `REPARACAO … intent=<id>`; (5) apagar a
intenção. Nenhum passo destrutivo, nenhuma evidência e nenhuma remoção de evidência
acontecem antes de (2) passar por inteiro.

Propriedades verificadas, do mais fraco para o mais forte:

| # | Propriedade | O que exclui |
| --- | --- | --- |
| P1 | `tamanho ≥ fimValido`; se o ficheiro não existir, `fimValido == ultimoLsn == 0` | log truncado por fora, volume desmontado |
| P2 | `fimValido == 0` ou o byte em `fimValido-1` é `\n` | fronteira a cair a meio de um registo |
| P3 | os `fimValido` bytes são integralmente consumidos por linhas completas | bytes órfãos |
| P4 | cada linha do prefixo é estruturalmente válida | lixo terminado dentro do prefixo |
| P5 | os LSN são `1..N` sem lacunas e `N == ultimoLsn` | prefixo válido mas de **outro** estado do log |
| P6 | `SHA-256(prefixo) == prefixoSha256`, quando presente | bit-flip dentro de um campo Base64 que continua a descodificar |
| P7 | se `tamanho > fimValido`, a cauda tem **exatamente** `descartados` bytes e nenhum `\n` | cauda com outro tamanho (bytes perdidos, ficheiro substituído) ou com registos completos para lá de `fimValido` |

P6 é necessária porque o Base64 tolera muitos bits alternados: um byte alterado pode manter
os 5 campos, o LSN e a continuidade. P7 é necessária porque sem ela `descartados` seria só um
número para o log de eventos, e não uma asserção verificável sobre o disco.

Três estados possíveis perante uma intenção pendente:

| `tamanho` | Interpretação | Ação |
| --- | --- | --- |
| `== fimValido` | a truncagem já terminou (crash entre truncar e emitir) | validar o prefixo e emitir **só** a evidência |
| `== fimValido + descartados` | a cauda ainda está, como descrita | validar, truncar e emitir |
| qualquer outro `> fimValido` | estado **não descrito** | **abortar** |

Como cada passo é idempotente, o arranque retoma a reparação em qualquer ponto de crash, e a
deduplicação do evento é feita **por campos**: a linha tem de ser válida, o `evento` tem de
ser exatamente `REPARACAO` e o `detalhe` tem de conter um sub-campo exatamente
`intent=<id>`. Procurar o id como substring suprimiria evidência (`intent=abc` casaria com
`intent=abc-outro`).

Uma intenção **ilegível** (cabeçalho errado, campo em falta, valor não numérico, hash que não
seja 64 hex) **aborta o arranque e não é apagada**: apagá-la esconderia a evidência de um
crash a meio da própria escrita, ou de uma alteração externa.

O arranque tem duas fases: **validar** (diário, intenção, compatibilidade P1–P7 e varrimento
do log, sem escrever nada) e **alterar** (cortar a cauda do diário, gravar a intenção,
truncar, emitir, apagar). Uma intenção incompatível aborta com os três ficheiros
byte-a-byte intactos.

### 6.4. Fail-stop

Se a escrita ou o `force(true)` falharem, o log tenta repor o estado anterior com
`truncate` + `force(true)`. Se **qualquer** das duas falhar:

- o `IOException` original sobe, com a falha da reposição em `getSuppressed()`;
- a instância fica **bloqueada** (`estaBloqueado()`), recusando escritas **antes de tocar no
  canal**;
- `/estado` assinala o estado e `/registar`, `#arquivo` e `/rajada` dizem que é preciso
  reiniciar;
- o ficheiro **não** é reparado às cegas: a cauda é tratada no arranque seguinte, com
  intenção e P1–P7.

O estado é um campo de instância `volatile`, não `static`: os testes ficam independentes e um
novo arranque começa sempre desbloqueado.

## 7. Chunks: texto em claro, cifra e `selados/`

### 7.1. Formato do texto em claro (antes de cifrar)

Tudo em **big-endian**. O chunk é construído em memória, completado com padding e só depois
cifrado.

| Offset | Tipo | Campo |
| --- | --- | --- |
| 0 | 6 bytes | `TPFCH1` (assinatura + versão) |
| 6 | int32 | `lenConteudo` |
| 10 | int32 | `numeroRegistos` |
| 14 | … | registos, por LSN: `corpo` **`int32 len(corpo)`** |
| 14+lenConteudo | zeros | padding até múltiplo de `PAD_BYTES` |

Corpo: `int64 lsn`, `int64 instante` (epoch millis, precisão de ms), `int32+bytes autor`,
`int32+bytes canal`, `int32+bytes texto`.

Notas de desenho:

- **O `int32` de tamanho fica no fim de cada corpo**, o que torna a leitura inversa possível:
  do fim do conteúdo lê-se o inteiro e recua-se exatamente esse número de bytes.
- **O padding não é distinguível por conteúdo** (são zeros, e um tamanho pode terminar em
  `0x00`); por isso o cabeçalho declara `lenConteudo` e o intervalo
  `[14+lenConteudo, total)` é validado como **integralmente nulo**.
- A leitura inversa valida o envelope (magic, alinhamento a `PAD_BYTES`, cabeçalho, padding)
  e reconstrói os registos por ordem de LSN.

### 7.2. Cifra

```
DEK     = HKDF-SHA256(MK, salt, info="tpf-chunk-v1")     (extrair + expandir 1 bloco)
cifra   = AES-256-GCM(texto com padding, nonce, tag 128 bits)
aad     = "tpf-v1" || keyVersion (4 bytes BE) || salt || nonce
chunkId = SHA-256 hexadecimal do texto cifrado, INCLUINDO a tag
```

`salt` tem 32 bytes e `nonce` 12, ambos de `SecureRandom` por chunk. `abrir` verifica, por
esta ordem: (1) **hash contra o `chunkId`**, (2) `keyVersion`, (3) autenticação GCM. O passo
(1) acontece antes de qualquer operação criptográfica e é o que torna a adulteração
detetável sem a chave.

Porque o `chunkId` é o hash do **cifrado** e não do claro: é o que faz do nome do ficheiro
uma verificação de integridade independente de quem guarda, sem revelar nada sobre o
conteúdo (com o hash do claro, um byte alterado no `.bin` continuaria a "validar", dois
chunks com o mesmo conteúdo teriam o mesmo id, e o id passaria a revelar igualdades).

### 7.3. `selados/`

```
selados/<chunkId>.bin   texto cifrado, incluindo a tag GCM
selados/<chunkId>.hdr   texto: "keyVersion;saltBase64;nonceBase64\n"
```

O nome do `.bin` é verificável: `sha256sum selados/<chunkId>.bin` devolve `<chunkId>`. O
`.hdr` é metadado do chunk (usa o mesmo id; não é o hash do seu próprio conteúdo). Ambos são
escritos com `force(true)` e a pasta é sincronizada no fim.

## 8. Catálogo e réplicas registadas

### 8.1. `catalogo.txt`

```
chunkId;lsnDe;lsnAte;tamanho;replicas;estado
9f2c…e1;101;150;1048592;A,B,D;DURAVEL
```

| Campo | Significado |
| --- | --- |
| `chunkId` | SHA-256 hexadecimal do conteúdo cifrado |
| `lsnDe` / `lsnAte` | intervalo de LSN coberto |
| `tamanho` | tamanho do `.bin` cifrado, incluindo a tag |
| `replicas` | cópias **confirmadas por `ACK`**, separadas por vírgulas (pode ser vazio) |
| `estado` | `SELADO` ou `DURAVEL` |

- `SELADO`: chunk cifrado e gravado, ainda sem quórum de `ACK`.
- `DURAVEL`: já atingiu `max(W_MIN, ⌊R/2⌋+1)` cópias confirmadas — com `R = 3` são **2**;
  com `R = 5` são **3**. Um chunk pode estar `DURAVEL` e a ser tentado até às R cópias.
- **Subreplicado não é estado**: é a condição `cópias < R`. Um chunk pode ser `DURAVEL` e
  subreplicado ao mesmo tempo (2/3).
- Todas as alterações reescrevem o ficheiro **atomicamente** (temporário + `force` +
  `ATOMIC_MOVE` + `fsync` da pasta).

### 8.2. `replicas.txt`

```
<id>;<chavePublicaB64>
```

Uma linha por réplica registada, ordenada por id, escrita atomicamente **só depois de uma
`PROVA` válida**. Um ficheiro malformado impede o líder de arrancar.

## 9. Hub, autenticação e colocação (E2-03)

### 9.1. Tópicos

| Tópico | Publica | Subscreve | Uso |
| --- | --- | --- | --- |
| `tpf-r-<id>` | líder | apenas a réplica `<id>` | `STORE`, `FETCH`, `DELETE`, `MANIFESTO`, `POSSE?`, `INVENTARIO?` dirigido |
| `tpf-ctl` | líder | todas as réplicas | difusões `MANIFESTO?` e `INVENTARIO?` |
| `tpf-lider` | réplicas | o líder, em processo | `ACK`, `DATA`, `INVENTARIO`, `MANIFESTO`, `POSSE`, `HB` |

Não há criação explícita de tópicos nem uma thread por tópico: um tópico é uma chave na
tabela de subscrições e `publish` percorre os subscritores.

### 9.2. Registo e autenticação

```
OLA;<id>                                  réplica já registada
OLA;<id>;<chavePublicaB64>;<token>        primeiro registo
DESAFIO;<nonceB64>                        hub → réplica
PROVA;<id>;<assinaturaB64>                réplica → hub
```

Máquina de estados por ligação: `NOVA → DESAFIADA → AUTENTICADA`. Mensagens fora de ordem,
segundo `OLA`, subscrição ou publicação no tópico de outra réplica desligam a ligação (1008)
e registam `ERRO`.

- O desafio tem 32 bytes de `SecureRandom`, é novo por ligação e é **descartado após uma
  tentativa**, mesmo que a assinatura falhe (impede replay).
- A assinatura cobre `tpf-registo|<id>|<nonceB64>` em UTF-8, com a chave **privada**; o hub
  verifica com a **pública**. Assinar só o nonce permitiria reutilizar a assinatura noutro
  contexto ou por outro id.
- O **token** (`/replica-token`, 24 bytes Base64 URL-safe, 10 min) é de **uso único** e é
  consumido **só depois de uma `PROVA` válida** — é a autorização para inscrever uma chave
  nova, não a autenticação em si. Nunca é escrito em `eventos-lider.txt` nem em
  `replicas.txt`.
- Uma réplica já registada tem de religar com `OLA;<id>`; se apresentar chave ou token, é
  recusada. Com `replicas.txt` perdido, é preciso um token novo.
- A ligação autenticada mais recente substitui a anterior do mesmo id.
- As mensagens entregues ao líder levam o **id autenticado da ligação**, não o id escrito na
  mensagem.

### 9.3. Heartbeats e estados

```
HB;<id>;<usados>;<quota>;<versaoManifesto>
```

- Enviado a cada `PERIODO_HB_MS` (2 s).
- `usados` é a soma dos `.bin` da réplica; `quota` é o limite configurado no arranque (não é
  o disco total).
- `livre = quota − usados − reservados`, com `reservados` gerido pelo líder.
- Estados: `VIVA`; após 6 s sem `HB` → `SUSPEITA`; após 10 s → `MORTA`. As transições são
  registadas como `ESTADO <id> <antigo> -> <novo>`.
- Só réplicas não `MORTA` são candidatas à colocação.

### 9.4. `Placement`

- Candidatas: `livre >= tamanho + MARGEM_BYTES` e réplicas não `MORTA`.
- `u` vem dos primeiros 53 bits de `SHA-256(chunkId + "|" + replicaId)`, mapeados para
  `(v + 0.5) / 2^53`, isto é `]0,1[`.
- Pontuação `livre^ALFA / -ln(u)`; ordenação decrescente; devolve até `count` réplicas.
- É **determinística** para o mesmo `chunkId` e o mesmo estado. Com `ALFA = 0` o espaço livre
  deixa de pesar na pontuação, mas continua a ser filtro de elegibilidade.

`reserveAndChoose` faz **escolha e reserva na mesma secção sincronizada**: sem isso, dois
chunks selados ao mesmo tempo podiam escolher a mesma réplica com base no mesmo espaço livre
e exceder a quota.

### 9.5. Escrita replicada: `STORE`, `ACK` e rondas

1. O chunk selado entra no catálogo como `SELADO`.
2. `reserveAndChoose(..., R, {})` escolhe e reserva.
3. `STORE;<chunkId>;<hdr>;<bin>` é publicado em `tpf-r-<id>` de cada escolhida.
4. Espera-se `ACK_TIMEOUT_MS` (4 s).
5. Um `ACK` só conta se: `sha256 == chunkId`; o id da mensagem é o **id autenticado** da
   ligação; e essa réplica recebeu o `STORE` deste chunk. Falhando, regista-se
   `ACK-REJEITADO` com o motivo e nada muda.
6. `ACK` válido: `Catalog.confirmar` acrescenta a cópia (e promove a `DURAVEL` no quórum), a
   reserva passa a `usados` e, com R cópias, a colocação conclui.
7. No fim do prazo: liberta reservas e nova ronda, excluindo as já tentadas, até R cópias ou
   `MAX_RONDAS` (3). As rondas continuam **mesmo depois de `DURAVEL`**, para repor as R
   cópias.
8. O `INVENTARIO` espontâneo que cada réplica envia ao autenticar-se é **ignorado enquanto a
   recuperação total decorre** (`LeaderBot.recuperandoTotal`), e `onInventario` nunca apaga
   chunks quando o catálogo está vazio: nesse instante não há forma de distinguir “chunk
   desconhecido” de “chunk ainda não recuperado”. Sem estas duas guardas, o inventário de uma
   réplica que se liga durante a recuperação apagaria os dados que a recuperação ia ler.

Casos limite: 2 réplicas dão `DURAVEL 2/3` (subreplicado); 1 réplica dá `SELADO 1/3` (o
quórum é 2); sem réplicas, `SUBREPLICADO 0/3` e o chunk fica no catálogo com lista vazia. O
registo em `registos.log` e o ficheiro em `selados/` continuam intactos — a falha de
replicação não invalida a escrita.

### 9.6. Eventos do líder

| Evento | Significado |
| --- | --- |
| `ARRANQUE` | chave, log, catálogo, hub, recuperação e comandos |
| `REPARACAO` | cauda parcial do log reparada (`intent=<id>`) |
| `REGISTO` | escrita durável no log |
| `SELADO` | chunk cifrado e gravado |
| `REGISTO-REPLICA` | réplica gravada em `replicas.txt` |
| `ESTADO` | transição `VIVA`/`SUSPEITA`/`MORTA` |
| `RONDA` | início de uma ronda de colocação |
| `STORE` | `STORE` publicado a uma réplica |
| `ACK` / `ACK-REJEITADO` | `ACK` aceite / recusado com motivo |
| `DURAVEL` | chunk atingiu o quórum |
| `SUBREPLICADO` | chunk com menos de R cópias |
| `REMOVIDA` | réplica removida por comando |
| `ERRO` | falhas de hub, protocolo, I/O ou colocação |


## 10. Manutenção da replicação (`Reconciler`)

Corre numa `ScheduledExecutorService` própria (`tpf-reconciler`), a cada
`RECONCILIACAO_MS` (5 s), e executa quatro fases **por esta ordem**. Uma exceção é registada
e a ronda seguinte acontece: um erro de I/O pontual não pode desligar a manutenção do
arquivo. Cada ronda regista `RONDA-RECONCILIACAO <ms>` para se poder medir o custo.

### 10.1. Reposição de cópias (`repararSubreplicados`)

Conta as cópias **confirmadas em réplicas não `MORTA`** — `VIVA` **e** `SUSPEITA` contam.
Uma réplica `SUSPEITA` normalmente só reiniciou ou perdeu rede por instantes; reparar nesse
estado lançaria uma avalanche de cópias inúteis (é o que a **Falha 4** provoca, ao contar só
as `VIVA` com uma réplica suspensa 10 s por `kill -STOP`).

- Chunk com menos de R cópias: evento `SUBREPLICADO <chunkId> <n>/<R>` e entrada numa fila
  de prioridade, **menos cópias primeiro**.
- No máximo `REPARACOES_POR_RONDA` (20) chunks por ronda.
- Destino por `reserveAndChoose`, **excluindo as réplicas que já têm o chunk**; a reserva é
  libertada se a reparação não chegar a enviar.
- Origem dos bytes: `selados/` se lá estiverem e o hash conferir; caso contrário `FETCH` a
  uma réplica viva, com o **hash verificado antes de reenviar**.
- `STORE` ao destino e evento `REPARACAO;<chunkId>;<origem>;<destino>`.
- O `ACK` entra pelo caminho da E2-03: `LeaderBot.enviarReparacao` cria (ou reutiliza) a
  colocação, marca o destino e agenda o prazo, pelo que um `ACK` de reparação é validado com
  as mesmas três condições e acrescenta a réplica ao catálogo.

### 10.2. Remoção do excesso (`removerExcesso`)

Com mais de R cópias: evento `EXCESSO`, `DELETE` às réplicas com **menos espaço livre** até
restarem R (as `MORTA` não são apagadas) e `REMOVIDO` por cada uma. É o que produz o
`DELETE` do excesso esperado no ensaio 11(a), quando A regressa com o manifesto v1, e o que
faz `/config r 2` convergir.

### 10.3. Desafios de posse (`desafiarPosse`)

**Um** `POSSE?` por ronda, a uma réplica e a um chunk sorteados, com um desafio **ainda não
usado**.

- Na selagem, o líder pré-calcula `DESAFIOS_POR_CHUNK = 8` desafios por chunk, cada um sobre
  uma janela aleatória de `DESAFIO_BYTES = 1024` do texto cifrado, e guarda-os em
  `desafios.txt` (`chunkId;inicio;comprimento;nonce;esperado`).
- `esperado = SHA-256(nonce || bytes[inicio, inicio+comprimento))`.
- **`desafios.txt` guarda apenas desafios não usados**: sortear remove a linha e reescreve o
  ficheiro. A não-reutilização passa a ser uma propriedade estrutural, não um campo — uma
  réplica que memorize a resposta deixaria de "passar" depois de apagar os bytes.
- Resposta errada ou ausência em `ACK_TIMEOUT_MS`: `POSSE_FALHOU` e **a cópia sai do
  catálogo**; a reparação repõe-na na ronda seguinte.
- Um chunk recuperado por recuperação total não tem desafios: eles são regenerados a partir
  dos bytes obtidos por `FETCH`, senão a secção de integridade do `ArquivoCheck` ficaria cega
  nos chunks antigos.

### 10.4. `onInventario(replica, chunkIds)`

Chamado em cada `INVENTARIO` (espontâneo ou resposta a `INVENTARIO?`):

- cópias de chunks **conhecidos** que ainda não estavam registadas são acrescentadas ao
  catálogo (`ACK <chunkId> <replica> (inventário)`);
- chunks que o catálogo **não conhece** geram `DELETE` (cópias órfãs de um `ACK` perdido);
- se a réplica estava `MORTA`, regista-se `REGRESSO <id>`.

### 10.5. Manifesto: formato, cifra e versão

O manifesto é uma **cópia cifrada e versionada do catálogo**:

1. `Catalog.paraManifesto()` serializa o catálogo com o **mesmo formato do `catalogo.txt`**
   (`chunkId;lsnDe;lsnAte;tamanho;replicas;estado`, ordenado por `chunkId`).
2. `Manifestos.cifrar` usa o `ChunkCrypto` (mesmo HKDF, AES-256-GCM e `aad`); o `chunkId` do
   manifesto é o SHA-256 do texto cifrado.
3. A **versão** é um inteiro crescente em `manifesto.versao`, escrito atomicamente antes do
   envio.
4. `MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` é enviado a todas as
   réplicas não `MORTA`, no respetivo `tpf-r-<id>`; evento `MANIFESTO;<versao>`.
5. A réplica guarda-o apenas se a versão for **superior** à que tem, anuncia a versão no `HB`
   e responde a `MANIFESTO?` (difusão em `tpf-ctl`) com os bytes opacos que guarda.

Duas consequências de desenho:

- **A réplica nunca decifra o manifesto** (nem os chunks). Por isso não consegue distinguir
  um manifesto autêntico de outro autêntico mas velho, nem detetar um forjado: a
  autenticidade é verificada **pelo líder**, pela tag GCM, depois do hash.
- **O manifesto é o mapa**: dá ao líder os `chunkId`, os intervalos de LSN, os tamanhos e as
  réplicas que os tinham. Sem ele, os chunks das réplicas são blobs ordenáveis apenas pelo
  acaso.

### 10.6. Porque `MANIFESTO_MS = 30000`

Publica-se a cada 30 s **ou** quando o catálogo muda (contador `Catalog.mutacoes`). O
manifesto cresce com o catálogo e é reescrito em todas as réplicas: republicá-lo a cada 5 s
multiplicaria o tráfego sem ganho de recuperabilidade. Do lado da recuperação total, 30 s de
atraso não perdem nada — o `INVENTARIO?` que se segue incorpora as alterações posteriores à
versão do manifesto. Qualquer valor seria seguro (a versão é monotónica), mas 30 s é o
compromisso entre frescura do mapa e volume de tráfego: com 100 chunks, o manifesto tem
~12 KB; com 5 000, ~600 KB por publicação.

Nota operacional: o hub tem um teto de 4 MiB por trama. O reconciliador recusa publicar um
manifesto acima de ~3,5 MB e regista `ERRO`, em vez de o perder em silêncio — o limite
prático é ~30 000 chunks.

### 10.7. Eventos novos

`SUBREPLICADO`, `REPARACAO`, `EXCESSO`, `DELETE` (ordem de apagar entregue), `REMOVIDO`
(remoção confirmada por inventário), `POSSE_FALHOU`, `REGRESSO`, `MANIFESTO <versao>`,
`MANIFESTO-ACEITE`, `RECUPERADO`, `RECUPERADO-POSTERIOR`, `INTEGRIDADE`, `CONFIG`.

`DELETE` e `REMOVIDO` são deliberadamente distintos: o protocolo não tem `ACK` de `DELETE`,
logo o envio da ordem não prova que a réplica apagou. `REMOVIDO` só é emitido quando um
inventário posterior dessa réplica deixa de anunciar o chunk.

## 11. Recuperação

### 11.1. Parcial (`/recuperar <de> <ate>`)

`Recovery.recuperar(de, ate)`:

1. `catalogo.chunksEntre(de, ate)`.
2. Por chunk, `pedirChunk`: réplicas não `MORTA` que têm o chunk, **ordenadas pela recência
   do último heartbeat** (o melhor indicador de resposta disponível); `FETCH` à primeira e
   espera de `DATA` até `ACK_TIMEOUT_MS`.
3. **`SHA-256(dados) == chunkId` antes de decifrar**; só depois `ChunkCrypto.abrir` (versão
   de chave, `aad`, tag GCM). Hash ou autenticação falhados: `INTEGRIDADE;<chunkId>;<replica>`
   e passa à seguinte; **sem resposta passa à seguinte sem registar `INTEGRIDADE`**.
4. Desserializa (`Chunk.lerInverso`), filtra o intervalo e devolve **ordenado por LSN**.
5. Se nenhuma cópia de um chunk for válida: `ERRO` e os LSN em falta são mostrados ao
   utilizador, junto com as réplicas usadas e as falhas de integridade.

A recuperação parcial **não lê `selados/` nem `registos.log`**: lê apenas das réplicas. É o
que a torna uma prova real de que a replicação funciona.

### 11.2. Total (`recuperarTudo()`)

Corre no arranque quando `master.key` existe mas **`catalogo.txt` não** (e `replicas.txt`
existe). Tem de correr **com o hub já à escuta** (é por ele que chegam os manifestos) e
**antes** da ligação ao Discord:

1. `MANIFESTO?` em `tpf-ctl`, **republicado a cada segundo** durante `ESPERA_MANIFESTO_MS`.
   Uma única difusão não serviria: no arranque do líder nenhuma réplica está ainda subscrita
   em `tpf-ctl`, porque a subscrição acontece depois da autenticação.
2. Abrir cada manifesto com a `master.key` e **aceitar a versão mais alta que autentica**;
   ignorar as restantes — as antigas (autênticas mas velhas), as adulteradas e as forjadas.
   Este é o ponto que a **Falha 5** desliga: aceitar o primeiro manifesto recebido faz com
   que uma réplica com v1 faça "regredir" o arquivo recuperado.
3. `Catalog.deManifesto` e `catalogo.substituirPor(...)`.
4. `INVENTARIO?` em `tpf-ctl`, também republicado, com as respostas **correlacionadas pelo
   campo `<pedido>`**: as espontâneas (`esp-…`) são registadas como `ignorado`/`descartado` e
   não tocam no catálogo; as que ecoam o pedido são retidas e aplicadas.
5. **Chunks posteriores ao manifesto.** Um `chunkId` anunciado por inventário e ausente do
   manifesto aceite é **posterior** a ele — a publicação do manifesto é periódica
   (`MANIFESTO_MS`), pelo que o mapa está sempre atrasado. Em vez de o tratar como
   desconhecido (o que o faria apagar), o líder obtém-no por `FETCH` a uma das réplicas que o
   anunciam, decifra-o para lhe conhecer o intervalo de LSN e **acrescenta-o ao catálogo** como
   `DURAVEL`, registando `RECUPERADO-POSTERIOR;<chunkId>;lsn=<a>-<b>;replicas=<…>`.
   Sobreposições de intervalo com entradas já conhecidas são recusadas.
   **Durante a recuperação o inventário nunca apaga**: a remoção de desconhecidos (`DELETE`)
   só se aplica em regime normal, com o catálogo completo e estável.
6. `FETCH` de **todos** os chunks do catálogo (incluindo os do passo 5), com hash verificado
   antes de decifrar.
7. `LogRegistos.reescrever(...)` (valida a sequência `1..N` **antes** de tocar no ficheiro,
   trunca, escreve tudo e faz `fsync`) e `catalogo.gravarAtomico()`. A numeração retoma no
   LSN seguinte ao último recuperado.
8. Evento `RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>` e `Manifestos.fixarMinimo(versao + 1)`.

A recuperação total reconstrói `registos.log` e `catalogo.txt`, mas **não** repovoa `selados/`:
os chunks ficam nas réplicas e as reparações seguintes usam `FETCH`.

### 11.3. Janela de durabilidade

Os registos que estavam **no chunk aberto**, ou selados mas ainda **sem `DURAVEL`**, não
existem em nenhuma réplica e perdem-se. A janela é

```
SELAGEM_MS + ACK_TIMEOUT_MS ≈ 5000 + 4000 = 9 s
```

É a janela entre "o registo entra no chunk" e "o chunk tem quórum de `ACK`". O `ArquivoCheck`
verifica-a: os registos perdidos têm de cair todos em *nunca selados* ou *selados sem
`DURAVEL`*, com **zero** na coluna dos duráveis.

Medição do ensaio 11(e), com falha `kill -9` durante `/rajada 300 100`: último LSN durável
antes da falha <n>, recuperados <m>, **perdidos <n−m>**, e o intervalo perdido contido no
chunk aberto indicado no diário da sessão anterior.

O primeiro ensaio desta bateria expôs um defeito que valeu a pena corrigir: a perda medida foi
de 70 registos, dos quais apenas ~20 correspondiam à janela; os outros ~50 eram de um chunk
**já `DURAVEL`** que a recuperação apagou, por o manifesto aceite ser anterior a ele e o
inventário o ter classificado como "desconhecido". A correção é o passo 5 de §11.2: chunks
posteriores ao manifesto são incorporados, nunca apagados.

### 11.4. Versão do manifesto depois da recuperação

A versão é persistida em `manifesto.versao`. Como a réplica rejeita versões iguais ou
inferiores, depois de recuperar o líder **fixa o mínimo na versão mais alta recuperada**, e a
seguinte é superior. Sem esta regra o sistema congelava: todas as réplicas recusariam o
primeiro manifesto novo e o catálogo deixaria de se propagar.

### 11.5. O que a recuperação não faz

- Não recupera um registo que nunca chegou a nenhuma réplica (a janela de §11.3).
- Não substitui o líder: a recuperação depende de um único processo que tenha a
  `master.key`. Eleger um substituto exigiria consenso sobre a versão do manifesto e sobre a
  ordem das escritas, e uma chave partilhada deixaria de ser raiz de confiança única.

## 12. Concorrência

### 12.1. Fontes

No E2-04 passam a existir **quatro** fontes de concorrência sobre o catálogo e o registo de
réplicas:

1. o **reconciliador** (thread `tpf-reconciler`, própria);
2. o **processamento de `ACK`/`DATA`/`INVENTARIO`/`POSSE`/`HB`** (thread única
   `tpf-hub-lider`, com fila limitada a 1024 — não bloqueia o JDA nem a thread do hub);
3. a **selagem** (thread `tpf-agendador`, que também trata os timeouts de ronda);
4. a **recuperação** (`/recuperar` corre na thread `tpf-rajada`).

### 12.2. Estruturas e proteção

| Estrutura | Proteção | Porquê |
| --- | --- | --- |
| `Catalog` | todos os métodos `synchronized`; devolvem **cópias** (`EntradaCatalogo.copia()`) | o reconciliador e o `receberAck` escrevem; ninguém pode ficar com referências mutáveis |
| `ReplicaRegistry` | `synchronized`; `reserveAndChoose` faz escolha + reserva na mesma secção | dois chunks não podem escolher a mesma réplica com o mesmo espaço livre |
| `colocacoes`, `chunkAberto` | `synchronized` na instância do `LeaderBot` | o timeout e a selagem entram pelo mesmo lock |
| `Pedidos` | `synchronized` só para registar/remover; **a espera é fora do lock** | esperar um `DATA` dentro do lock bloquearia todos os `ACK` |
| `Manifestos`, `Desafios` | `synchronized` + escrita atómica | versão e pool de desafios têm de ser monotónicos |
| `PubSubHub.subscricoes` | lock próprio, lock por ligação | sem partilha com o catálogo |

### 12.3. Como se evita ler o catálogo a meio de um `ACK`

`receberAck` é `synchronized` na instância do `LeaderBot` e altera o catálogo dentro de um
método `synchronized` do `Catalog`; o reconciliador só lê pelos métodos do `Catalog`, que
nunca expõem um estado parcial (o `confirmar` atualiza cópias e estado **antes** de libertar
o lock) e devolvem cópias. Não existe nenhum "ler, decidir, escrever" que atravesse dois
locks, e nenhum método devolve estruturas internas mutáveis. Sem estas regras, o
reconciliador poderia ver as cópias a menos (e reparar o que não precisa) ou a mais (e apagar
uma cópia que acabou de chegar), com a decisão errada a durar uma ronda inteira.

### 12.4. Esperas fora dos locks

`Pedidos` correlaciona pedido e resposta (`d-…` para `DATA`, `i-…` para `INVENTARIO`,
`p-…` para `POSSE`) e a espera (`CompletableFuture.get(ACK_TIMEOUT_MS)`) acontece **na thread
do reconciliador ou da recuperação**, nunca sob o lock do `LeaderBot`. Se o `FETCH` fosse
esperado dentro do lock, um `ACK` que chegasse durante essa espera ficaria em fila e a
colocação expirava — um deadlock lógico. O `MANIFESTO` não tem `<pedido>`: é recolhido por
janela de tempo (`ESPERA_MANIFESTO_MS`).

## 13. Comandos Discord

Todos os comandos só funcionam no canal `#arquivo`; os marcados com *(admin)* exigem o papel
`admin-arquivo`.

| Comando | O que faz |
| --- | --- |
| `/registar <texto>` | regista pelo caminho de duas fases e responde com o LSN; o texto é guardado **exatamente** como submetido (sem `trim`) |
| `/estado` | último LSN; por réplica estado/ocupação/nº de chunks; no catálogo `SELADO`/`DURAVEL`; `R`, contagens `<R`/`=R`/`>R`; versão do manifesto, reparações em curso, desafios pendentes; estado do chunk aberto e `fail-stop` |
| `/config r <n>` *(admin)* | altera R em execução (`Catalog.setR` + `fatorR` volátil); o reconciliador converge em ≤ `RECONCILIACAO_MS`, repondo cópias se aumentou ou apagando o excesso se baixou |
| `/recuperar <de> <ate>` | recuperação parcial a partir das réplicas; responde com os registos, as réplicas usadas, as falhas de integridade e os LSN em falta |
| `/replica-token` *(admin)* | gera um token de uso único numa resposta **efémera** (nunca escrito em ficheiros) |
| `/replica-remover <id>` *(admin)* | revoga a chave, desliga a réplica **e retira as cópias dela do catálogo**, para o reconciliador as repor noutras réplicas |
| `/rajada <n> <intervalo_ms>` *(admin)* | injeta n registos sintéticos pelo mesmo caminho de `/registar` |

O texto de `/registar` e das mensagens de `#arquivo` não é aparado: `isBlank()` valida e
`trim()` muta, e só se apara o que é *token* (por exemplo o `<id>` de `/replica-remover`).

## 14. `ArquivoCheck`

```
ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]
```

Lê **apenas** ficheiros (nunca a rede) e produz seis secções:

1. **Durabilidade** — LSN da execução de referência em falta no `registos.log` final,
   separados em *nunca selados*, *selados sem `DURAVEL`* e a anomalia *selados e `DURAVEL`*
   (perda de registos duráveis). A execução de referência é reconstruída a partir de
   `REGISTO` em `eventos-lider.txt`, dos intervalos do catálogo e do próprio log.
2. **Replicação final** — por chunk, as réplicas que o têm **de facto** comparadas com o
   catálogo, distinguindo *falta* (catálogo diz que tem, disco não), *sobra* (cópia órfã) e
   *não-verificável* (réplica não passada na linha de comandos); contagens de chunks com
   `<R`, `=R`, `>R` cópias.
3. **Ocupação** — por réplica, bytes usados, quota (lida do evento `ARRANQUE`), percentagem e
   desvio-padrão das percentagens (populacional). Uma percentagem acima de 100% assinala
   `ESTOURO DE QUOTA` (é o que a **Falha 1** produz).
4. **Reparações** — com `falhas.txt` (`<replica>;<instante>`): instante de `MORTA`, primeira
   `REPARACAO`, último `ACK` correspondente e número de chunks reparados.
5. **Zero-knowledge** — nenhum ficheiro das réplicas (e, a título informativo, de `selados/`)
   contém **9 caracteres consecutivos** presentes em `registos.log`. Nove e não oito, porque
   "texto com mais de 8 caracteres" é exatamente "9 caracteres consecutivos iguais".
6. **Integridade** — `INTEGRIDADE` e `POSSE_FALHOU`, por réplica, incluindo os que a própria
   réplica registou nos seus eventos.

Termina com um veredicto e um **código de saída**: `0` só quando não há registos duráveis
perdidos nem ocorrências de texto em claro; `1` caso contrário.

```bash
cd tpf-lider
mvn -q compile
java -cp target/classes tpf.ArquivoCheck \
     dados-lider /tmp/tpf/A /tmp/tpf/B /tmp/tpf/C /tmp/tpf/D /tmp/tpf/falhas.txt
```

## 15. Ensaios e tabelas

Configuração de referência: 4 réplicas (A, B, C, D), R = 3, α = 1, quotas 8/2/4/6 MB. As
falhas provocam-se com `kill -9 <pid>`, `kill -STOP` e `kill -CONT`. Guardar sempre as
pastas e o `falhas.txt` para o `ArquivoCheck`.

### 15.1. Métricas de desempenho

| Ensaio | Configuração | Chunks | Cópias (min/med/max) | Reparações | Excesso removido | Duração | Ocupação (desvio-padrão) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 11(a) reprodução da Figura 4 | 90 registos, falha de A, +5 registos, recuperação total | | | | | | |
| 11(b) colocação | `/rajada 400 50`, α = 0 | | | | | | |
| 11(b) colocação | `/rajada 400 50`, α = 1 | | | | | | |
| 11(b) colocação | `/rajada 400 50`, α = 2 | | | | | | |
| 11(c) falha de réplica | `/rajada 300 100`, 3 falhas com réplicas diferentes | | | | | | |
| 11(d) alteração de R | `/config r 2`, `4`, `3`; réplica E de 10 MB; 200 registos | | | | | | |
| 11(e) falha do líder | `/rajada 300 100`, apagamento total e recuperação | | | | | | |
| 11(e′) manifesto antigo | como 11(e) com `manifesto.bin` de uma réplica trocado por um antigo | | | | | | |
| 11(f) adulteração | 1 byte em B, 2 ficheiros trocados em C, 3 apagados em D | | | | | | |

Métricas a registar por ensaio: tempo até convergir para R cópias, número de chunks
reparados, número de `DELETE` do excesso, ocupação por réplica e desvio-padrão, e a parte dos
chunks novos recebida por E em 11(d).

### 15.2. Cenários de falha

| Cenário | Escritas aceites durante a falha | Menor nº de cópias de um chunk | Registos perdidos | Quem detetou, e quando | Reposição automática? |
| --- | --- | --- | --- | --- | --- |
| 11(a) A falha, regressa com manifesto v1 | | | | | |
| 11(c) réplica morta durante `/rajada` | | | | | |
| 11(e) líder morto e recuperado | | | | | |
| 11(f) `.bin` alterado em B | | | | | |
| 11(f) dois `.bin` trocados em C | | | | | |
| 11(f) três `.bin` apagados em D | | | | | |
| Falha 1 — reserva desativada | | | | | |
| Falha 2 — `chunkId` do claro | | | | | |
| Falha 3 — `ACK` antes de gravar | | | | | |
| Falha 4 — só réplicas `VIVA` | | | | | |
| Falha 5 — aceita o primeiro manifesto | | | | | |
| Falha 6 — `nonce` fixo a zero | | | | | |

As falhas injetadas ativam-se por propriedade (`-Dtpf.falha=<n>`) e repetem o ensaio
indicado: 1 com `/rajada 200 10` (o `ArquivoCheck` deteta a sobreposição de quotas na secção
3); 2 e 6 afetam a cifra; 3 faz a réplica confirmar antes de gravar; 4 muda a contagem de
cópias; 5 muda a escolha do manifesto.

### 15.3. Pacote de evidência de cada ensaio

Um ensaio só conta como executado quando existir a pasta com os artefactos e a saída do
`ArquivoCheck`. Por ensaio, guardar:

```
ensaio-11a/
├── config.txt          # linha de comandos completa (-Dtpf.*, quotas, R) e versão do Java
├── lider/              # dados-lider/ (registos.log, catalogo.txt, eventos-lider.txt,
│                       # manifesto.versao, desafios.txt, selados/) + cópia de master.key
├── A/ B/ C/ D/         # cada pasta de réplica: dados-X/ + eventos-X.txt
├── falhas.txt          # <replica>;<instante ISO-8601> por cada falha injetada
├── console-lider.log   # stdout do líder
├── console-A.log …     # stdout de cada réplica
└── arquivocheck.txt    # saída completa da ferramenta (6 secções + veredicto)
```

Regra de fecho: o ensaio está concluído quando `arquivocheck.txt` existe **e** o seu código de
saída está registado em `config.txt`. Código `0` significa, ao mesmo tempo, **0 registos
duráveis perdidos** e **0 ocorrências de texto em claro**.

Correspondência entre as células das tabelas 15.1/15.2 e a evidência:

| Célula | Fonte |
| --- | --- |
| Escritas aceites durante a falha | nº de `REGISTO` em `eventos-lider.txt` entre `ESTADO … -> MORTA` e `… -> VIVA` |
| Menor nº de cópias de um chunk | `ArquivoCheck` §2 (cópias **reais**); mínimo dos `SUBREPLICADO <chunk> n/R` |
| Registos perdidos | `ArquivoCheck` §1: *nunca selados* + *selados sem `DURAVEL`* (a coluna dos duráveis é 0) |
| Quem detetou, e quando | instante de `ESTADO`, `POSSE_FALHOU`, `INTEGRIDADE` ou `REGRESSO` |
| Reposição automática? | `REPARACAO;<chunk>;<origem>;<destino>` seguido do `ACK` dessa cópia |
| Tempo de convergência | do primeiro `SUBREPLICADO` ao último `ACK` de reparação |
| Ocupação e desvio-padrão | `ArquivoCheck` §3 |
| Chunks reparados / excesso removido | contagens de `REPARACAO` e de `REMOVIDO` na janela |

Linux / macOS:

```bash
mkdir -p ensaio-11a && cd ensaio-11a
java -jar tpf-lider.jar 2>&1 | tee console-lider.log
(cd A && java -jar tpf-replica.jar A ws://localhost:8765 8388608 2>&1 | tee ../console-A.log)
echo "A;$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> falhas.txt
java -cp tpf-lider.jar tpf.ArquivoCheck lider A B C D falhas.txt | tee arquivocheck.txt
```

Windows (PowerShell):

```powershell
New-Item -ItemType Directory ensaio-11a | Out-Null; cd ensaio-11a
java -jar tpf-lider.jar 2>&1 | Tee-Object console-lider.log
cd A; java -jar ..\tpf-replica.jar A ws://localhost:8765 8388608 2>&1 | Tee-Object ..\console-A.log; cd ..
"A;$((Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'))" | Add-Content falhas.txt
java -cp tpf-lider.jar tpf.ArquivoCheck lider A B C D falhas.txt | Tee-Object arquivocheck.txt
$LASTEXITCODE | Add-Content config.txt
```

Suspender e retomar processos, para os ensaios 11(c) e Falha 4: em Linux/macOS `kill -STOP
<pid>` / `kill -CONT <pid>`; em Windows não existe equivalente nativo — usar
`pssuspend <pid>` e `pssuspend -r <pid>` (Sysinternals) e `taskkill /F /PID <pid>` para a
falha definitiva.

### 15.4. Testes automatizados do E2-04

```bash
cd tpf-lider   && mvn -q test
cd tpf-replica && mvn -q test
```

| Classe | O que fixa |
| --- | --- |
| `WireMensagensTest` | `HB` com 5 campos: `versaoManifesto` aceita `0` (réplica sem manifesto) e rejeita negativos, não numéricos, campo vazio e valores acima de `Integer.MAX_VALUE`; `INVENTARIO` com `<pedido>` e `<n>` coerente com a lista |
| `ReplicaRegistryTest` | transições `VIVA`/`SUSPEITA`/`MORTA`, `reserveAndChoose` atómico entre duas threads, `confirmarReserva`/`libertar` |
| `LeaderBotReplicacaoTest` | `STORE`/`ACK`, as três rejeições de `ACK`, quórum de durabilidade, nova ronda após `ACK_TIMEOUT_MS` |
| `LeaderBotHubIntegracaoTest` | caminho completo `OLA → PROVA → SUB → STORE → ACK` através do hub, sem rede |
| `PubSubHubTest` | máquina `NOVA → DESAFIADA → AUTENTICADA`, tokens de uso único, autorização de tópicos |
| `WireTest` (réplica) | `DATA`, `MANIFESTO`, `POSSE` e descodificação de `FETCH`/`DELETE`/`POSSE?`/`MANIFESTO?`/`INVENTARIO?` |
| `ArmazemTest` / `ManifestoLocalTest` | manifesto excluído de `usados` e do inventário; só aceita versões superiores; par `.bin`/`.hdr` validado no arranque |

## 16. Questões de reflexão

1. **Porque é o catálogo, e não as réplicas, que torna os dados recuperáveis?** As réplicas
   guardam blobs cifrados endereçados por hash: sem o catálogo não há LSN, não há ordem, não
   há intervalos e não existe a noção de "registos 1..N". Perder o catálogo e manter os
   chunks é ficar com as páginas de um livro baralhadas e ilegíveis. Mas o inverso também é
   verdadeiro, e foi observado no ensaio: o catálogo reconstruído é um **mapa atrasado** e, se
   for tratado como fronteira do tempo, a recuperação destrói dados válidos — foi o que
   aconteceu quando um chunk `DURAVEL` posterior ao manifesto foi apagado como
   "desconhecido". A regra é, por isso, **confiar no mapa para reconstruir e desconfiar dele
   para apagar**: o que as réplicas anunciam e o manifesto não descreve é posterior a ele e
   tem de ser incorporado. A recuperabilidade vem do catálogo **mais** do inventário das
   réplicas; um sem o outro perde dados.
2. **c1 quando A regressa em t = 62 s com o manifesto v1.** O líder já publicou v2/v3. A
   réplica **rejeita** v1 (só aceita versões superiores) e, na recuperação total, v1 é
   **ignorado** por não ser a versão mais alta que autentica. O `INVENTARIO` de A revela que
   ela tem c1, o `STORE` repõe a cópia que faltava e o excesso é apagado com `DELETE`. Uma
   réplica não consegue fazer passar um manifesto falso porque não tem a `master.key`: não
   consegue produzir um cifrado cujo `chunkId` coincida com o hash declarado nem cuja tag GCM
   valide.
3. **Que informação dá o manifesto v3 a uma réplica que o guarda?** Dá-lhe a versão, o
   `chunkId` (hash do cifrado), os metadados públicos e o tamanho: o suficiente para saber
   que está desatualizada e para o reenviar. Em modelo zero-knowledge aprende **só isso** —
   nem os LSN, nem os autores, nem quantos registos, porque nada disso é decifrável sem a
   chave.
4. **Porque o `chunkId` é o hash do cifrado e não do claro?** É o que faz do nome do ficheiro
   uma verificação de integridade independente de quem guarda e o que permite detetar
   alterações sem a chave. Com a **Falha 2** (id do claro) o id deixaria de verificar o que
   está em disco: um byte alterado no `.bin` continuaria a validar, dois chunks com o mesmo
   conteúdo teriam o mesmo id (deduplicação acidental) e o id passaria a revelar igualdades
   entre conteúdos.
5. **Onde está, no código,** o `aad`, a verificação do hash antes de decifrar e a escolha da
   versão mais alta? O `aad` constrói-se em `ChunkCrypto.aad` (`"tpf-v1" || keyVersion ||
   salt || nonce`); a verificação do hash antes de decifrar é o passo 1 de
   `ChunkCrypto.abrir`, reutilizado por `Recovery.pedirChunk` e `Manifestos.abrir`;
   `Recovery.recuperarTudo` ordena os manifestos por versão decrescente e aceita o primeiro
   que `Manifestos.abrir` conseguir abrir, fixando depois `Manifestos.fixarMinimo`.
6. **Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante um `ACK`?**
   Pode ver as cópias a menos (e reparar chunks que já estão completos, gastando espaço e
   tráfego) ou a mais (e apagar uma cópia acabada de confirmar), com a decisão errada a
   durar uma ronda inteira. Evitou-se por três regras: só operações `synchronized` no
   `Catalog`, devolução de **cópias** em vez de referências, e nenhum "ler-decidir-escrever"
   a atravessar dois locks.
7. **Porque é que as cópias de réplicas `SUSPEITA` continuam a contar?** Porque `SUSPEITA` é
   quase sempre um reinício ou uma perda de rede momentânea: os chunks continuam no disco e
   voltam a estar disponíveis no segundo seguinte. Contando só as `VIVA` (**Falha 4**), um
   `kill -STOP` de 10 s faria o sistema crer que perdeu uma réplica e lançaria uma reparação
   de dezenas de chunks, seguida de `DELETE` do excesso quando ela voltasse — I/O inútil e
   risco de oscilação.
8. **Quantos registos se perderam no 11(e)?** Os que estavam no chunk aberto ou selados à
   espera de `ACK`: a janela é `SELAGEM_MS + ACK_TIMEOUT_MS` ≈ 9 s. O `ArquivoCheck` confirma-o
   ao classificá-los todos como *nunca selados* ou *selados sem `DURAVEL`*, com zero na coluna
   dos duráveis — e é essa a diferença face ao defeito descrito em §11.3, em que os registos
   perdidos estavam num chunk durável e foram apagados pela própria recuperação. Medição:
   <preencher com o ensaio após a correção>.
9. **Porque é que os desafios de posse são pré-calculados e não podem ser reutilizados?**
   Porque o líder precisa do valor **esperado** para comparar, e só o pode calcular com os
   bytes do chunk: pré-calculá-los na selagem evita obter e decifrar o chunk em cada ronda.
   Não podem ser reutilizados porque uma réplica poderia memorizar a resposta e continuaria a
   passar mesmo depois de apagar os bytes; sortear e remover a linha de `desafios.txt` torna a
   não-reutilização estrutural.
10. **Que problema novo surge ao substituir o líder único por vários candidatos que partilhem
    a `master.key`?** O **consenso**: quem decide a versão seguinte do manifesto e a ordem
    das escritas. Dois líderes podem emitir versões concorrentes e catálogos divergentes,
    ambos autênticos, e as réplicas aceitariam a primeira que chegasse. Pior: a chave
    partilhada deixa de ser raiz de confiança única — qualquer candidato pode forjar
    manifestos e chunks indistinguíveis dos verdadeiros. Resolver isto exige eleição com
    quórum, replicação do log entre líderes, ou uma chave por líder com um registo assinado
    de quem é o titular.

## 17. Limitações e decisões conhecidas

- **Um único líder.** Não há eleição nem replicação do líder; a recuperação depende de um
  processo com a `master.key`.
- **Sem `NACK`.** Uma recusa de `STORE` (quota, hash, I/O) é silenciosa: o líder descobre pelo
  fim do prazo.
- **A quota é uma promessa da réplica.** O líder confia no `HB`; uma réplica maliciosa pode
  mentir. Os desafios de posse provam posse dos bytes, mas só da janela sorteada (1 KiB).
- **As réplicas não verificam o que servem.** No `FETCH`/`POSSE?` devolvem bytes e hashes do
  que está em disco; a deteção é do líder e a reposição é do reconciliador.
- **A janela de durabilidade existe.** Entre 0 e ~9 s de registos podem perder-se numa falha
  total do líder; é o preço de não ter um protocolo de consenso.
- **O manifesto é um mapa atrasado, não uma fronteira do tempo.** Entre duas publicações
  (`MANIFESTO_MS = 30 s`, ou a ronda seguinte do reconciliador) podem existir chunks duráveis
  nas réplicas que o manifesto ainda não descreve. A recuperação total tem de os **incorporar**
  a partir do inventário, nunca apagá-los: tratá-los como "desconhecidos" destrói dados
  válidos. Este defeito existiu e foi corrigido; a sua manifestação mediu-se no ensaio 11(e).
- **A remoção de chunks desconhecidos é oportunista** em regime normal: depende de o `DELETE`
  alcançar a réplica. Uma cópia órfã que sobreviva permanece até à próxima ligação dessa réplica
  e é visível no `ArquivoCheck` §2 como `sobra=`.
- **Subreplicação residual.** Com menos réplicas do que R (ou todas cheias), o chunk fica
  subreplicado e `SELADO`; o `/estado` mostra-o e o reconciliador tenta em cada ronda.
- **O manifesto tem limite de tamanho** (4 MiB por trama); acima de ~30 000 chunks é preciso
  aumentá-lo ou particionar o manifesto.

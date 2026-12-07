# tpf-replica · Sprint E2-04 (armazenamento cego, manifesto e desafios de posse)

Serviço que cede espaço ao arquivo distribuído do TPF. Liga-se ao **hub de
publish/subscribe** do líder por WebSocket, autentica-se com Ed25519, guarda os
chunks **cifrados** que lhe são enviados e confirma-os com `ACK` depois de os ter
em disco. Guarda também, como **bytes opacos**, o manifesto cifrado do catálogo.

A réplica **nunca** recebe nem guarda a `master.key`, o catálogo em claro, o
manifesto em claro ou os registos em claro: só vê bytes opacos, o `chunkId`
(hash do conteúdo cifrado) e o cabeçalho público do chunk
(`keyVersion;salt;nonce`).

Faz parte do E2-04. O líder está em [`../tpf-lider`](../tpf-lider/README.md).

## 1. Requisitos e compilação

Requisitos: **Java 17 ou superior** e **Maven**. Não há dependências de runtime
além do JDK (`java.net.http.WebSocket` e `java.security`); os testes usam JUnit 5.

```bash
cd tpf-replica
mvn -q package           # gera target/tpf-replica-1.0.jar
mvn -q test              # testes unitários
```

## 2. Arrancar

```
ReplicaService <id> <url> <quotaBytes> [token]
```

| Argumento | Exemplo | Significado |
| --- | --- | --- |
| `<id>` | `A` | identificador da réplica: letras, dígitos, `_` e `-`, até 32 caracteres |
| `<url>` | `ws://localhost:8765` | URL do hub (`ws://` ou `wss://`) |
| `<quotaBytes>` | `8388608` | espaço máximo em disco para `.bin` (8 MB no exemplo) |
| `[token]` | `kQ…` | token de uso único gerado por `/replica-token`; obrigatório no primeiro registo |

Com o jar:

```bash
java -jar target/tpf-replica-1.0.jar A ws://localhost:8765 8388608 <token>
```

Com o Maven:

```bash
mvn -q compile exec:java -Dexec.args="A ws://localhost:8765 8388608 <token>"
```

O `<token>` só é necessário no **primeiro** registo do `id` (ou se o líder tiver
perdido `replicas.txt`). Depois de a chave estar registada, basta:

```bash
java -jar target/tpf-replica-1.0.jar A ws://localhost:8765 8388608
```

O token é entregue pelo administrador a partir da resposta efémera de
`/replica-token` no Discord. Não ponha o token em ficheiros versionados.

### 2.1. Lançar quatro réplicas

O exemplo do enunciado usa quotas de 8, 2, 4 e 6 MB. O líder deve estar a correr.
Gere quatro tokens, um por réplica, e arranque cada uma numa pasta própria:

```bash
mkdir -p /tmp/tpf/A && cd /tmp/tpf/A
java -jar /caminho/para/tpf-replica/target/tpf-replica-1.0.jar A ws://localhost:8765 8388608 <tokenA>

mkdir -p /tmp/tpf/B && cd /tmp/tpf/B
java -jar /caminho/para/tpf-replica/target/tpf-replica-1.0.jar B ws://localhost:8765 2097152 <tokenB>

mkdir -p /tmp/tpf/C && cd /tmp/tpf/C
java -jar /caminho/para/tpf-replica/target/tpf-replica-1.0.jar C ws://localhost:8765 4194304 <tokenC>

mkdir -p /tmp/tpf/D && cd /tmp/tpf/D
java -jar /caminho/para/tpf-replica/target/tpf-replica-1.0.jar D ws://localhost:8765 6291456 <tokenD>
```

Também pode correr todas na mesma pasta: os ficheiros de dados e de eventos
incluem o `<id>`, pelo que não colidem.

### 2.2. Propriedades do sistema

| Propriedade | Omissão | Significado |
| --- | --- | --- |
| `tpf.periodo` | `2000` | `PERIODO_HB_MS`: intervalo entre heartbeats |
| `tpf.backoffMin` | `1000` | espera mínima de religação |
| `tpf.backoffMax` | `30000` | espera máxima de religação |

Devem coincidir com as do líder quando são alteradas:

```bash
java -Dtpf.periodo=2000 -Dtpf.backoffMin=1000 -Dtpf.backoffMax=30000 \
     -jar target/tpf-replica-1.0.jar A ws://localhost:8765 8388608 <token>
```

A janela e o número de desafios de posse (`DESAFIO_BYTES`, `DESAFIOS_POR_CHUNK`)
são decididos **pelo líder**, no momento da selagem; a réplica não tem
configuração própria para eles. Os prazos com que o líder espera respostas
(`ACK_TIMEOUT_MS`, `ESPERA_MANIFESTO_MS`, `RECONCILIACAO_MS`) também são só do
líder.

## 3. Ficheiros

O serviço cria na pasta onde arranca:

```
dados-<id>/
├── chave-privada.der     # Ed25519 em PKCS#8, permissões rw------- (só o dono)
├── chave-publica.der     # Ed25519 em X.509, permissões rw-------
├── <chunkId>.bin         # texto cifrado + tag GCM (nunca texto em claro)
├── <chunkId>.hdr         # keyVersion;salt;nonce (metadados públicos do chunk)
├── manifesto.bin         # texto cifrado do manifesto (catálogo) — opaco
└── manifesto.hdr         # versao;chunkId;versaoChave;salt;nonce — metadados públicos

eventos-<id>.txt          # diário de eventos: instante;evento;detalhe
```

- O nome de cada `.bin` é o **SHA-256 do seu conteúdo**, pelo que qualquer pessoa
  pode verificar a integridade sem decifrar:
  `sha256sum dados-A/<chunkId>.bin` devolve `<chunkId>`.
- **O manifesto não é um chunk.** `manifesto.bin` (e o seu `manifesto.hdr`) é
  deliberadamente **excluído** do cálculo de `usados` e do `INVENTARIO`: um
  `chunkId` válido é sempre 64 dígitos hexadecimais, e `manifesto` não o é. Sem
  esta exclusão, o manifesto consumiria quota e apareceria ao líder como um chunk
  chamado `manifesto`, que ele tentaria apagar com `DELETE` em ciclo.
- O par de chaves é criado no primeiro arranque. Se um dos ficheiros faltar ou não
  formar um par válido, a réplica **recusa arrancar** em vez de gerar uma
  identidade nova por cima da antiga (tal como o líder faz com a `master.key`).
  Para aceitar um registo novo, remova os dois ficheiros conscientemente.
- `usados` é sempre recalculado somando os `.bin` da pasta no arranque; a
  contabilidade em memória é atualizada a cada `STORE` e a cada `DELETE`.
- A quota é aplicada ao tamanho do `.bin` (texto cifrado + 16 bytes de tag); o
  `.hdr` e o manifesto não entram na conta.

## 4. Protocolo

As mensagens circulam dentro do envelope do hub (`PUB;<topico>;<mensagem>`), os
campos são separados por `;` e os bytes vão em Base64.

| Mensagem | Direção | Tópico |
| --- | --- | --- |
| `OLA`, `PROVA`, `SUB` | réplica → hub | direto |
| `DESAFIO` | hub → réplica | direto |
| `STORE;<chunkId>;<hdr>;<bin>` | líder → réplica | `tpf-r-<id>` |
| `FETCH;<pedido>;<chunkId>` | líder → réplica | `tpf-r-<id>` |
| `DATA;<id>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | réplica → líder | `tpf-lider` |
| `DELETE;<chunkId>` | líder → réplica | `tpf-r-<id>` |
| `MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | ambos | `tpf-r-<id>` / `tpf-lider` |
| `MANIFESTO?;<pedido>` | líder → todas | `tpf-ctl` |
| `INVENTARIO?;<pedido>` | líder → réplica ou todas | `tpf-r-<id>` / `tpf-ctl` |
| `INVENTARIO;<id>;<pedido>;<n>;<chunkId>,…` | réplica → líder | `tpf-lider` |
| `POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>` | líder → réplica | `tpf-r-<id>` |
| `POSSE;<id>;<pedido>;<sha256>` | réplica → líder | `tpf-lider` |
| `ACK;<id>;<chunkId>;<sha256>` | réplica → líder | `tpf-lider` |
| `HB;<id>;<usados>;<quota>;<versaoManifesto>` | réplica → líder | `tpf-lider` |

## 5. Comportamento

### 5.1. Ligação, registo e autenticação

1. No arranque, lê ou cria o par Ed25519, calcula `usados` somando os `.bin` e lê
   a versão do manifesto guardado.
2. Abre `java.net.http.WebSocket` para o URL indicado.
3. Ao abrir, envia `OLA;<id>;<chavePublicaB64>;<token>` no primeiro registo, ou
   `OLA;<id>` nas ligações seguintes.
4. O hub responde com `DESAFIO;<nonceB64>` (32 bytes de `SecureRandom`, novo por
   ligação). A réplica assina `tpf-registo|<id>|<nonceB64>` em UTF-8 com a chave
   privada e envia `PROVA;<id>;<assinaturaB64>`.
5. Em seguida subscreve `tpf-r-<id>` e `tpf-ctl`, publica o **inventário
   espontâneo** e um `HB`:

   ```
   PUB;tpf-lider;INVENTARIO;A;esp-1;2;<chunkId1>,<chunkId2>
   PUB;tpf-lider;HB;A;<usados>;<quota>;<versaoManifesto>
   ```

   O `<pedido>` do inventário espontâneo é gerado localmente (`esp-<n>`); serve
   apenas para correlacionar respostas a `INVENTARIO?`, que é outro caso.
6. A partir daí publica o `HB` a cada `PERIODO_HB_MS`, sempre com a **versão do
   manifesto** que tem guardada.

Se a ligação cair (erro, fecho, líder em baixo), volta a ligar com **backoff
exponencial**: 1 s, 2 s, 4 s, 8 s, 16 s, 30 s, 30 s, … O atraso volta a 1 s
depois de uma ligação bem-sucedida (`onOpen`). Os intervalos ficam registados
como `RELIGAR <ms>` em `eventos-<id>.txt`.

### 5.2. `STORE`

O líder envia `PUB;tpf-r-<id>;STORE;<chunkId>;<hdrB64>;<binB64>`. A réplica:

1. descodifica o Base64;
2. calcula o SHA-256 do `.bin`; se for diferente de `chunkId`, recusa e regista
   `ERRO` (não grava, não responde);
3. se `<chunkId>.bin` **já existe** e o seu conteúdo continua a ter SHA-256 igual
   ao `chunkId`, responde `OK` **sem reescrever** e sem passar pela quota — um
   duplicado é um `ACK` idempotente e não consome espaço novo (mesmo com a quota
   cheia). Se faltar o `.hdr`, completa-o; se o `.bin` existente estiver
   corrompido, recusa com `HASH`;
4. só para um chunk **novo**, se `usados + tamanho > quota`, recusa e regista
   `QUOTA` (não responde `ACK`; o líder expira o prazo e tenta outra réplica);
5. grava `<chunkId>.hdr` e `<chunkId>.bin` com ficheiro temporário +
   `ATOMIC_MOVE`, `force(true)` e `fsync` ao diretório; atualiza `usados`;
6. **só depois** publica `PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>`.

Um `STORE` de um chunk que já existe responde `ACK` **sem reescrever** os
ficheiros (o `chunkId` é o hash do conteúdo, logo o chunk é imutável). Um
duplicado registra `STORE` («já existia»), nunca `QUOTA`.

Não há mensagem de recusa: a réplica simplesmente **não responde** quando recusa,
e o líder só descobre pelo fim do prazo.

### 5.3. `FETCH` → `DATA`

```
FETCH;9;<chunkId>                                     líder → tpf-r-A
DATA;A;9;<chunkId>;1;<saltB64>;<nonceB64>;<dadosB64>  réplica → tpf-lider
```

1. A réplica lê `<chunkId>.bin` e `<chunkId>.hdr`.
2. **Interpreta o `.hdr`** (metadado público: `keyVersion;salt;nonce`) para
   preencher os três campos do `DATA`. Isto não expõe nada: o `.hdr` nunca foi
   secreto e continua a não haver um único byte em claro.
3. Responde `DATA` com o texto cifrado em Base64.
4. **Se o chunk não existir, não responde.** A réplica não verifica nem corrige o
   que devolve: quem valida o hash e a tag GCM é o líder, que ao fim do prazo
   tenta outra réplica.

### 5.4. `DELETE`

```
DELETE;<chunkId>     líder → tpf-r-A
```

Apaga `<chunkId>.bin` e `<chunkId>.hdr`, faz `fsync` ao diretório, desconta o
tamanho de `usados` e regista `REMOVIDO`. É usado para retirar o excesso de
cópias (quando uma réplica regressa ou quando R diminui) e para apagar chunks que
o catálogo não conhece — por exemplo, cópias órfãs de um `ACK` perdido.

### 5.5. `MANIFESTO` e `MANIFESTO?`

```
MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dadosB64>
```

- A réplica **só aceita versões estritamente superiores** à que tem guardada.
  Versão igual ou inferior é ignorada em silêncio — é o que faz o ensaio 11(a):
  A regressa com o manifesto v1 e o líder já vai em v2/v3.
- Guarda `dadosB64` em `manifesto.bin` e os metadados em `manifesto.hdr`
  (`versao;chunkId;versaoChave;salt;nonce`). A escrita é **atómica**, primeiro o
  `.bin` e só depois o `.hdr` — um `.bin` novo com um `.hdr` velho nunca é
  servido para responder, porque é o `.hdr` que declara a versão.
- Depois de guardar, publica logo um `HB` com a nova versão (não espera pelo
  ciclo periódico), para o líder saber que a propagação chegou.

```
MANIFESTO?;<pedido>     líder → tpf-ctl (difusão)
```

A réplica responde em `tpf-lider` repetindo o `MANIFESTO` que tem guardado —
**bytes opacos**, sem decifrar nada. Quem não tem manifesto não responde. Antes
de responder, confirma que o SHA-256 do `manifesto.bin` continua igual ao
`chunkId` guardado; se não estiver, recusa responder e regista `ERRO`. É esta
mensagem que permite ao líder reconstruir o catálogo quando perde o disco.

### 5.6. `INVENTARIO?`

```
INVENTARIO?;<pedido>                      líder → tpf-r-A ou tpf-ctl
INVENTARIO;A;<pedido>;<n>;<chunkId>,…     réplica → tpf-lider
```

Responde com a lista de `chunkId` que tem em `dados-A/` (sem o manifesto). É
usada na recuperação total e para o líder reconciliar o catálogo com o disco
real: as cópias em excesso geram `DELETE` e os chunks desconhecidos são apagados.

### 5.7. `POSSE?` → `POSSE`

```
POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>
POSSE;A;<pedido>;<sha256(nonce || bytes)>
```

1. Lê `comprimento` bytes a partir de `inicio` (offset no **texto cifrado**).
2. Calcula `SHA-256(nonce_decodificado || esses bytes)`.
3. Responde `POSSE` com o hexadecimal.

A réplica não sabe o que o líder espera nem o que está a testar: só devolve o
resumo de um intervalo. Se o ficheiro não existir ou o intervalo for inválido,
**não responde** — o líder conta como `POSSE_FALHOU` ao fim do prazo, retira a
cópia do catálogo e repõe-na na ronda seguinte. Os desafios são pré-calculados
pelo líder, um por ronda e nunca repetidos.

### 5.8. Eventos

`eventos-<id>.txt` tem uma linha por evento, em UTF-8:

```
instante;evento;detalhe\n
```

| Evento | Quando | Exemplo de detalhe |
| --- | --- | --- |
| `ARRANQUE` | arranque do processo | `id=A url=ws://localhost:8765 quota=8388608 chaves=criadas usados=0 chunks=0 manifesto=v3` |
| `LIGADO` | ligação WebSocket aberta | `ws://localhost:8765` |
| `DESLIGADO` | ligação fechada | `ligação fechada (1006)` ou `shutdown` |
| `RELIGAR` | próxima tentativa agendada | `1000` (milissegundos) |
| `STORE` | chunk gravado (ou já existente) | `chunkId=… bytes=8208 usados=8208` |
| `FETCH` | chunk entregue ao líder | `chunkId=… bytes=8208` |
| `REMOVIDO` | chunk apagado por `DELETE` | `chunkId=… bytes=8208 usados=0` |
| `MANIFESTO` | manifesto de versão superior guardado | `v3 chunkId=…` |
| `QUOTA` | `STORE` recusado por falta de espaço | `chunkId=… bytes=… usados=… quota=…` |
| `ERRO` | hash errado, Base64 inválido, falha de I/O ou de ligação | `INTEGRIDADE: …` |

O token **nunca** é escrito no diário.

## 6. O que a réplica vê e não vê

| Vê | Não vê |
| --- | --- |
| `chunkId` (SHA-256 do texto cifrado) | o conteúdo dos registos, autores e canais |
| `keyVersion`, `salt`, `nonce` — e **interpreta-os** no `FETCH` | a `master.key` e a DEK |
| o tamanho do `.bin` e o instante em que o recebeu | os LSN e o número de registos do chunk |
| o manifesto **cifrado** e a sua versão | o catálogo em claro e o conteúdo do manifesto |
| as mensagens do seu tópico e de `tpf-ctl` | que outras réplicas têm o mesmo chunk |
| o seu próprio `usados`/`quota` | o que os desafios de posse estão a testar |

A réplica consegue verificar a integridade (o nome é o hash) e a autenticidade
(o líder verifica o GCM), mas não consegue decifrar. Alterar um byte do `.bin`
muda o hash e é detetado; trocar dois chunks válidos entre si mantém cada hash
válido, mas o líder deteta-o pelo `chunkId` pedido e, no E2-04, também pelos
desafios de posse e pelos `DELETE` resultantes do `INVENTARIO`.

O `manifesto.hdr` contém `versao`, `chunkId`, `versaoChave`, `salt` e `nonce` — os
mesmos campos públicos que viajam no `MANIFESTO`. É o que permite responder a
`MANIFESTO?` sem guardar a mensagem original.

## 7. Concorrência

A réplica tem quatro contextos:

- a thread do `java.net.http.WebSocket`, que entrega as tramas ao `Ouvinte`;
- o `processador` (uma thread), que processa as mensagens por ordem — `DESAFIO`
  antes das `SUB`/`PUB`, e cada `STORE`/`FETCH`/`DELETE`/`POSSE?` de forma
  atómica;
- a `SessaoEnvio` (uma thread), que serializa `sendText` (o JDK só permite um
  envio pendente por ligação) e preserva a ordem `PROVA`, `SUB`, `PUB`, `ACK`,
  `DATA`, `POSSE`;
- o `agendador` (uma thread), que publica heartbeats e agenda religações.

`Armazem`, `ManifestoLocal` e `EventosReplica` são `synchronized`. O `Armazem` e o
`ManifestoLocal` só são chamados pelo `processador`, mas a sincronização protege
também os testes e garante que o `HB` do agendador lê uma versão de manifesto
coerente. A fila de envio é uma `LinkedBlockingQueue`; não há escritas
concorrentes no mesmo ficheiro. O `Armazem` atualiza `usados`, `escritas` e o
próprio ficheiro dentro do mesmo lock, pelo que um `ACK` nunca observa um estado
intermédio.

Consequência a ter em conta nos ensaios: como há **um único** `processador`, um
`FETCH` de um chunk grande atrasa os `STORE` que cheguem logo a seguir. É
aceitável (o líder tem `ACK_TIMEOUT_MS` de folga), mas explica variações de
latência nas medições.

As operações duráveis em ficheiros usam `Fs.sincronizarPasta`, um helper local
deste projeto que tenta fazer `fsync` do diretório depois de renomeações
atómicas; a operação é best-effort em sistemas de ficheiros que não suportam
abrir diretórios como `FileChannel`.

## 8. Testes

```bash
mvn -q test
grep -h "Tests run" target/surefire-reports/*.txt
```

- `WireTest` — round-trip de OLA/PROVA/SUB/PUB/HB/INVENTARIO/ACK/STORE e dos
  novos FETCH/DELETE/MANIFESTO/MANIFESTO?/INVENTARIO?/POSSE?/DATA/POSSE, com
  rejeição de mensagens malformadas.
- `ChavesTest` — criação e recarregamento do par, assinatura verificável,
  permissões `rw-------`, par incompleto, par incoerente e ficheiro corrompido.
- `ArmazemTest` — gravação de `.bin`/`.hdr`, nome = SHA-256, recusa por quota,
  recusa por hash errado, `STORE` duplicado sem reescrita, `usados` recalculados
  no arranque, `.hdr` em falta e `.bin` corrompido; **novos**: `ler`,
  `apagar` (com atualização de `usados` e evento `REMOVIDO`), `lerIntervalo` e a
  exclusão de `manifesto.bin` de `usados` e do inventário.
- `ManifestoLocalTest` — versão igual/inferior ignorada, versão superior aceite,
  escrita atómica dos dois ficheiros, `mensagem()` reconstrói o `MANIFESTO` e
  deteta um `manifesto.bin` alterado.

Os testes não abrem sockets nem precisam do líder; a interação real foi
verificada manualmente com o hub e está descrita no README do líder.

## 9. Limitações e decisões

- **Sem TLS nos ensaios (`ws://`).** O conteúdo dos chunks continua cifrado; um
  observador da rede vê o token, os ids, os tamanhos e o ritmo. `wss://` é
  suportado pelo JDK e pode ser usado sem alterar o código.
- **O token vai na linha de comandos.** Fica visível em `ps`/histórico; nos
  ensaios locais é aceitável. O token é de uso único e expira em 10 minutos.
- **A quota é uma promessa local.** `usados` é a soma dos `.bin`; se um ficheiro
  for apagado por fora, a réplica só o deteta no arranque seguinte (ou quando
  fizer o inventário). Uma réplica maliciosa pode mentir no `HB`; os desafios de
  posse são o que prova que os bytes existem — e só cobrem a janela sorteada
  (1 KiB por desafio), pelo que uma alteração fora de todas as janelas pode
  escapar.
- **Um `STORE` recusado não envia resposta negativa.** Não há `NACK` no
  protocolo: o líder expira `ACK_TIMEOUT_MS` e tenta outra réplica.
- **O manifesto ocupa espaço que não é contabilizado.** `manifesto.bin` fica fora
  de `usados` e da quota (é pequeno e não é gerido pelo `Placement`); em troca,
  pode haver uma pequena sobreposição em relação à quota real do disco.
- **Dois ficheiros para o manifesto.** A versão e os metadados públicos vivem em
  `manifesto.hdr`, porque o formato do `MANIFESTO` os exige separados do
  ciphertext. São escritos por esta ordem (bin → hdr), com renomeação atómica; um
  crash entre os dois deixa um `.bin` sem `.hdr` correspondente, que é ignorado
  até o líder reenviar o manifesto.
- **Um manifesto antigo numa réplica não é detetado por ela.** A réplica não tem
  a `master.key`, logo não distingue um manifesto autêntico de outro autêntico
  mas velho. Quem decide é o líder, na recuperação total, escolhendo a **versão
  mais alta que autentica** — e é isso que a Falha 5 desliga.
- **A réplica não verifica o que serve.** No `FETCH` e no `POSSE?` devolve bytes e
  um hash do que está em disco; se o ficheiro estiver adulterado, a deteção é do
  líder (`INTEGRIDADE`/`POSSE_FALHOU`) e a reposição vem do reconciliador.
- **Chaves e dados em pastas relativas.** Arrancar a réplica noutra pasta cria uma
  identidade nova; para manter a mesma, arranque sempre na mesma pasta ou copie
  `dados-<id>/` (sobretudo as chaves). Se as chaves forem perdidas ou
  regeneradas, o `id` já registado continua associado à chave antiga: é preciso
  `/replica-remover <id>` no líder antes de registrar a chave nova.

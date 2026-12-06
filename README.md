# MPComm — Trabalho Final de Sistemas Distribuídos — Parte 2

**Aplicação:** sistema distribuído de reservas de ingressos com réplicas SQLite e comunicação multicast UDP confiável, mantendo ordenação FIFO por emissor.

Baseado no [MPComm do professor](https://github.com/professorfabio/MPComm) e na [entrega anterior do grupo (Parte 1)](https://github.com/sebastiaocfneto/MPComm-SD-Parte1).

**UFG — Ciência da Computação — Sistemas Distribuídos (2026/2)**

| Integrante | Matrícula |
| --- | --- |
| Islabelle Vitoria Mendonca Bastos | 202306973 |
| Felipe Sucupira de Oliveira | 202301439 |
| Sebastião Correa Fraga Neto | 202301487 |

## 1. Objetivo

Na Parte 1, os peers apenas trocavam identificadores de mensagens. Nesta etapa, cada peer passa a representar **uma réplica de um sistema de reservas**, com seu próprio banco de dados, e as mensagens propagam comandos com significado para o negócio: reservar ou cancelar um assento.

A ordem de processamento importa: com apenas um assento disponível, duas reservas concorrentes podem escolher vencedores diferentes em réplicas distintas. A entrega **reproduz o problema**, mas **não o resolve com ordenação total** — mecanismo previsto para uma etapa posterior.

### Escopo implementado

- Reservar um assento (`RESERVE`): aceita se estiver livre; caso contrário, rejeita.
- Cancelar uma reserva (`CANCEL`): só o titular pode cancelar.
- Consultar disponibilidade, titulares e histórico de comandos, em cada réplica.
- Replicar comandos reais entre peers por sockets UDP (fan-out), incluindo `ACK`, retransmissões, descarte de duplicatas e entrega FIFO por emissor.
- Manter bancos SQLite independentes e persistentes por processo.
- Comparar os estados das réplicas e registrar a ordem de execução de cada uma.
- Reproduzir um cenário de conflito controlado e cenários sem conflito.
- Executar pelo terminal sem dependências externas, inclusive no Windows.

**Nota:** neste projeto, “multicast” é o envio de datagramas UDP para todos os demais membros do grupo (*fan-out unicast*), como na base fornecida pelo professor. Não é multicast IP nativo.

## 2. Executar rapidamente

Requer **Python 3.11+** e não requer `pip install`, Docker, PostgreSQL ou serviços pagos.

Na raiz do projeto, execute no PowerShell:

```powershell
python --version
python -m unittest discover -s tests -v
python run_ticketing.py --scenario independent
python run_ticketing.py --scenario conflict
python run_ticketing.py --scenario fifo
python run_ticketing.py --scenario workflow
```

Cada comando de demonstração inicia automaticamente **um gerenciador e três réplicas como processos independentes**, com portas locais temporárias e bancos SQLite separados. Ao final, encerra os processos e mantém as evidências em `logs/ticketing_.../` (não versionadas).

**Resultado esperado:** `FIFO=True`, `complete=True` em todas as rodadas. Para `independent`, `fifo` e `workflow`, espera-se `replicas_equal=True`; para `conflict`, `replicas_equal=False` **por projeto**. Há injeção controlada de perda de `DATA` e `ACK`; retransmissões positivas são esperadas.

### Interagir como usuário

```powershell
python console_ticketing.py
```

Comandos disponíveis (digite `help` para listar):

```text
status
reserve A A1 Ana
status
cancel B A1 Ana
status
race A2 Bruno Carla
history A
quit
```

`reserve` e `cancel` criam rodadas de multicast; `status` faz consultas RPC aos bancos de cada réplica; `race` propõe duas reservas locais concorrentes, deliberadamente sem coordenação total. **Após `race`, é normal que os resultados sejam divergentes.**

Para executar um roteiro pronto, sem digitar:

```powershell
python console_ticketing.py --script examples/roteiro_console.txt
```

Para executar um plano de operações personalizado em JSON:

```powershell
python run_ticketing.py --plan examples/plano_personalizado.json
```

O arquivo de plano especifica assentos e rodadas, com uma lista de comandos para A, B e C. Os comandos possuem `command_id`, `op`, `event_id`, `seat_id` e `customer`. Cada rodada termina antes de a próxima começar, mas dentro da mesma rodada as operações de emissores distintos **não têm uma ordem global definida**.

Para executar cinco réplicas (A–E):

```powershell
python run_ticketing.py --scenario conflict --peers 5
```

Para desligar a injeção artificial de perda:

```powershell
python run_ticketing.py --scenario workflow --drop-data-every 0 --drop-ack-every 0
```

## 3. Arquitetura

```mermaid
flowchart TB
    CLI[Terminal / cliente de demonstração]
    GM[GroupMngr.py<br/>Registro de membros via XML-RPC]
    CLI -->|controle RPC| A
    CLI -->|controle RPC| B
    CLI -->|controle RPC| C
    A -. registro RPC .-> GM
    B -. registro RPC .-> GM
    C -. registro RPC .-> GM
    subgraph Replicas [Três processos e três bancos independentes]
      A[Peer A<br/>Aplicação + FIFO UDP] --> DA[(SQLite A)]
      B[Peer B<br/>Aplicação + FIFO UDP] --> DB[(SQLite B)]
      C[Peer C<br/>Aplicação + FIFO UDP] --> DC[(SQLite C)]
    end
    A <-->|UDP DATA/ACK/FIN| B
    B <-->|UDP DATA/ACK/FIN| C
    A <-->|UDP DATA/ACK/FIN| C
```

- **Plano de controle:** XML-RPC/HTTP sobre TCP para descoberta, preparação das rodadas, consulta de estado e coleta de evidências.
- **Plano de dados:** sockets UDP reais entre peers para disseminar comandos.
- **Aplicação:** máquina de estados de reservas em `ticketing/store.py`.
- **Persistência:** um arquivo `.sqlite3` por réplica; nenhuma réplica consulta o banco de outra diretamente.
- **Ordenação:** `reliable_multicast.py` conserva a fila de espera e o número de sequência esperado **separadamente para cada emissor**.
- **Coordenação do experimento:** `run_ticketing.py` prepara todos os peers, aplica as escritas locais de uma rodada e então libera o envio multicast. Essa barreira serve para reproduzir operações locais concorrentes; **não é um protocolo de ordenação global**.

| Arquivo | Responsabilidade |
| --- | --- |
| `ticketing/store.py` | Reserva, cancelamento, validação, histórico idempotente e SQLite por peer |
| `ticketing/scenarios.py` | Planos e exemplos de execução reproduzíveis |
| `ticketing_peer.py` | Processo de réplica: RPC, recepção/envio UDP e consulta local |
| `reliable_multicast.py` | Protocolo UDP confiável com contagens por emissor e payload de comando |
| `run_ticketing.py` | Orquestra processos, cenários e relatórios de consistência |
| `console_ticketing.py` | Interface de terminal com comandos de aplicação |
| `GroupMngr.py`, `rpc_utils.py` | Descoberta e utilitários do plano de controle |
| `peerCommunicatorUDP.py`, `comparisonServer.py`, `demo_local.py` | Experimento legado da Parte 1, preservado para regressão |
| `tests/` | Testes de domínio, protocolo, persistência e integração multiprocessos |

## 4. Semântica e ordenação

Exemplo de comando multicasted de A:

```json
{
  "type": "DATA",
  "round": "id-da-rodada",
  "src": "A",
  "seq": 0,
  "command": {
    "command_id": "race-A",
    "op": "RESERVE",
    "event_id": "concert-2026",
    "seat_id": "A1",
    "customer": "Ana"
  }
}
```

Para cada emissor, o receptor só entrega a sequência `n` depois de entregar todas as anteriores. O pacote é confirmado por `ACK`; em caso de perda transitória de `DATA` ou `ACK`, há retransmissão. Duplicatas da mesma sequência não reaplicam a operação. O banco também mantém `command_id` único para idempotência.

**Exemplo sem conflito:** A reserva A1 para Ana e B reserva A2 para Bruno. A ordem cruzada pode variar, mas as operações são independentes; todas as réplicas terminam com o mesmo estoque.

**Exemplo com conflito:** A reserva A1 para Ana e B reserva A1 para Bruno na mesma rodada. A e B registram seus próprios comandos localmente antes da disseminação (barreira de demonstração). Ao receber o outro comando, cada uma rejeita a segunda reserva. Assim, ambas recebem os mesmos comandos e respeitam FIFO, mas ficam com **titulares diferentes para A1**. C pode escolher qualquer um conforme a ordem efetiva de recepção.

**Importante:** `replicas_equal=False` no conflito **não é falha da confiabilidade UDP**; é a limitação de consistência esperada sem coordenação entre emissores. O sistema **não pode ser usado para venda real de ingressos** dessa forma.

## 5. Testes e resultados

```powershell
python -m unittest discover -s tests -v
```

A suíte inclui os **oito testes originais da Parte 1**, mais testes de reserva/cancelamento, idempotência, persistência, FIFO com payload, planos inválidos e cenários multiprocessos com perdas reais simuladas.

A aplicação foi validada localmente com Python 3.13, três processos de réplica, bancos SQLite separados e UDP em `127.0.0.1`. A suíte passou com **19 testes**. Relatórios resumidos de execuções reais estão em `evidencias/`. As contagens de retransmissões podem variar conforme a máquina.

| Cenário | FIFO | Entrega completa | Estados idênticos? |
| --- | --- | --- | --- |
| `independent` | Sim | Sim | Sim |
| `fifo` | Sim | Sim | Sim |
| `workflow` | Sim | Sim | Sim |
| `conflict` | Sim | Sim | **Não (esperado)** |

O relatório JSON gerado em cada execução contém a sequência de comandos recebidos por peer, resultados individuais (`ACCEPTED` / `REJECTED`), retransmissões, verificação FIFO e snapshots das réplicas. É possível abrir os arquivos `.sqlite3` com qualquer visualizador SQLite, ou consultar os resultados pelo terminal.

## 6. Limitações conhecidas e próximos passos

- FIFO **não** garante ordem total, convergência em conflitos, nem atomicidade global de reservas.
- Escritas são aplicadas localmente antes da confirmação pelos demais peers nos cenários de demonstração. Os retornos locais **não são confirmações de uma reserva global**.
- Trata perda transitória de datagramas e ACKs; não oferece consenso, tolerância a partição permanente, recuperação automática de queda de nó nem reconfiguração do grupo durante a rodada.
- A barreira de escritas locais é **intencionalmente controlada**, para a divergência ser reproduzível, sem depender de escalonamento aleatório do SO.
- Os experimentos automatizados usam localhost; não demonstram escalabilidade geográfica.
- A interface é CLI, sem site, pagamentos, estoque dinâmico ou autenticação.
- Os servidores XML-RPC/UDP não usam criptografia nem autenticação: executar apenas em ambiente local ou rede controlada.

**Continuidade do trabalho:** a Parte 3 poderá introduzir ordenação total dos comandos para que todas as réplicas apliquem reservas conflitantes na mesma ordem, verificando se isso elimina as divergências observadas aqui. A Parte 4 poderá avaliar uma coordenação mais leve. Nenhum desses mecanismos foi antecipado nesta entrega.

## 7. Entrega

Esta pasta corresponde **somente à Parte 2**. O enunciado solicita novo repositório GitHub com código e documentação. O projeto da Parte 1 permanece preservado em seu próprio repositório. A gravação de vídeo não é exigida expressamente na descrição específica da Parte 2 enviada ao grupo; confirmar a regra geral do trabalho caso necessário.

Para reproduzir a entrega, basta clonar o repositório da Parte 2, executar os testes e um dos comandos acima. Não é necessário configurar servidor externo.

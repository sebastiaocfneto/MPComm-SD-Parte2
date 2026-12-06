# Evidências reais — Parte 2

Os arquivos deste diretório são derivados de execuções locais de `run_ticketing.py` em 06/12/2026, usando três processos independentes, UDP em localhost, XML-RPC e SQLite por peer.

- `resultado_cenarios.json`: síntese real das quatro demonstrações (FIFO, completude, convergência e estados finais).
- `conflito_relatorio_completo.json`: relatório integral do cenário de disputa pelo assento A1, incluindo eventos entregues em cada réplica e resultados de aplicação.

A injeção controlada foi `--drop-data-every 1 --drop-ack-every 3`. Isso descarta a primeira tentativa de cada `DATA` selecionado e de alguns ACKs, mas permite a retransmissão recuperar os pacotes. O número de retransmissões não é um valor fixo da aplicação.

**Interpretação:** `states_equal=false` no conflito é o resultado esperado **apesar** de FIFO/completude aprovados. Não é uma falha dos testes nem promessa de consistência forte.

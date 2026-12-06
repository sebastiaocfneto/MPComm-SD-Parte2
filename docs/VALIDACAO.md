# Guia de validação e demonstração

## 1. Compilação e testes

Não há build/pip; use Python 3.11+.

```powershell
python -m unittest discover -s tests -v
```

**Critério:** suíte com 19 testes e resultado `OK`.

## 2. Fluxo de negócio correto

```powershell
python run_ticketing.py --scenario workflow
```

Três rodadas, operações RESERVE A1 para Ana, CANCEL A1 por Ana e RESERVE A1 para Carla. Em cada rodada os estados devem ser idênticos, com `FIFO=True` e `complete=True`.

## 3. Conflito e limitação de FIFO

```powershell
python run_ticketing.py --scenario conflict
```

Verifique o resultado das réplicas A e B (Ana vs Bruno no mesmo assento), mesmo com `FIFO=True` e `complete=True`. Essa é a demonstração central de ordenação crítica.

## 4. Consultar estados por RPC

```powershell
python console_ticketing.py --script examples/roteiro_console.txt
```

O console apresenta consultas, alterações e histórico em SQLite. `race` cria duas escritas concorrentes e mostra que não existe um resultado global seguro.

## 5. Evidências

Cada execução gera `logs/ticketing_.../report.json` e um `.sqlite3` para cada peer. `logs/` fica fora do Git para não versionar artefatos temporários. Os exemplos em `evidencias/` mostram resultados reais locais já validados.

Não concluir que o projeto oferece consistência forte, tolerância a crash ou a partições de rede. Esses recursos não foram implementados.

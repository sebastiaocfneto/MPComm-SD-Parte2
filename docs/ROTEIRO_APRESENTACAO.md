# Demonstração técnica — Parte 2 (sugestão)

O enunciado específico da Parte 2 pede apenas URL do repositório e documentação. Este roteiro serve para a apresentação em aula ou eventual gravação, se solicitada.

**Integrante 1 — problema e aplicação:** explicar que a Parte 1 transportava números de sequência sem significado. Agora cada peer guarda sua própria base SQLite de assentos e entende `RESERVE`/`CANCEL`. Mostrar o diagrama da seção 3 do README.

**Integrante 2 — implementação:** abrir `ticketing/store.py`, `ticketing_peer.py` e `reliable_multicast.py`. Explicar XML-RPC para preparar/consultar, UDP para propagar comandos, ACK/reenvio, FIFO e deduplicação. Destacar que não é multicast IP nativo.

**Integrante 3 — demonstração:** executar `python run_ticketing.py --scenario independent` (estados iguais), depois `python run_ticketing.py --scenario conflict` (estados diferentes), e `python -m unittest discover -s tests -v` (testes). Mostrar `logs/.../report.json` e os campos `fifo_valid`, `complete`, `states_equal` e `states`.

**Conclusão conjunta:** o exemplo de reservas revela o limite da FIFO por emissor; a Parte 3 precisará estabelecer uma ordem global para as reservas concorrentes. Não afirmar que a Parte 2 já resolveu inconsistência nem que tolera quedas permanentes.

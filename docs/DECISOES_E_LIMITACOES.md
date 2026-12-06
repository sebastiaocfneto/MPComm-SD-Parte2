# Decisões de projeto — Parte 2

1. **Aplicação escolhida:** reservas de assentos de show. A disputa por um recurso exclusivo é um exemplo pequeno e reproduzível de comando não comutativo.
2. **Uma instância SQLite por peer:** evita a falsa consistência produzida por compartilhar um banco de dados entre processos.
3. **XML-RPC para controle e UDP para dados:** aproveita os protocolos trabalhados na Parte 1, respeitando o contrato original da disciplina.
4. **FIFO por emissor, sem ordem total:** demonstrar explicitamente a divergência antes de introduzir coordenação avançada nas próximas entregas.
5. **Barreira local-first:** apenas para o cenário didático de duas reservas concorrentes; todos os peers aplicam os comandos locais antes do início da transmissão. Essa sincronização do experimento não define qualquer ordem entre emissores ou impede a divergência.
6. **Rodadas finitas e CLI:** reduzem infraestrutura e permitem executar tudo com `python`, sem instalação de ferramentas externas. Cada rodada pode enviar um número distinto de comandos por peer, inclusive zero.
7. **Idempotência e regras de negócio:** cada comando tem ID único. Rejeições fazem parte do histórico e não são erros de transmissão.
8. **Falhas intencionais e verificáveis:** simular perda transitória de `DATA` e `ACK` e comprovar recuperação, sem alegar tolerância a crash ou à divisão de rede.
9. **Evidência auditável:** JSON com histórico de entregas, resultados de comandos, snapshots de cada banco e validações de FIFO e completude.

## Hipóteses

- Grupo de peers fixo durante uma rodada.
- Comandos bem formados e clientes autorizados a acessá-los no laboratório.
- Os exemplos são executados em localhost, sem requisitos de escala geográfica ou segurança de produção.
- Três réplicas por padrão; mais réplicas são configuráveis para demonstração.

## Pontos para a Parte 3

- Definir um único ponto de linearização da decisão de reserva ou uma ordem total de comandos.
- Garantir que todos os peers executem o mesmo fluxo de alterações **na mesma ordem**.
- Comparar taxas de convergência, quantidade de mensagens e efeitos em caso de falha.

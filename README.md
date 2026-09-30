# Projeto-Maestro
MAESTRO.zip --> ORQUESTRADOR PURO PARA RODAR COM DEMAIS DISPOSITOS EXTERNOS//
MAESTRO_simulação.zip --> SIMULA SOLICITAÇÕES | GERADOR EXTERNO DE TAREFAS (OPEN CLAW) |APENAS ROBÔS MOBILE E KINOVA

MAESTRO:
a)Ativa o Kafka;
b)Executa o Servidor (server.py);
c)Executa o action manager (actionmanager.py);
d)A partir deste momento podem ativivar os demais relementos externos; 
e)Caso seja necessário, é possível simular os robôs e 3 agentes IoTs através da pasta /simuladores  

MAESTRO_Simulação:
a)Ativa o Kafka;
b) Executa o Servidor (server.py);
c) Executa o Action Manager (actionmanager.py);
d) Executa o simulador do Gerador Externo de Tarefas (consumidor_solicitacoes_mobile_kinova.py): localize a parte de objetos no código para indicar os objetos que o Kinova pode pegar.
e) Ative os robôs físicos Mobile e Kinova ou então gere a simulação deles através da pasta /simuladores
f) Execute  o simulador aleatório de solicitações (gerador_solicitacoes_mobile_kinova.py): ocalize a parte de objetos no código para indicar os objetos que o Kinova pode pegar.

ARQUIVOS EXTRAS: [Podem necessitar de edicções]
Caso seja necessário, existem arquivos para copiar textos representando solicitações humanas.
Gerador de Soliitações IoT apenas com os atuadores cadastrados até o momento.
Gerador de Tarefas Externos baseados nos 5 agentes simulados.

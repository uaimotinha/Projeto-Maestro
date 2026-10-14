# Projeto-Maestro
ATUALIZAÇÃO CONFLUENT kAFKA<br>
A instalação dever seguir agora o guia atualizado para Windows ou Linux<br>
A pasta atual do servidor é a pasta zipada MAESTRO CONFLUENT KAFKA<br>
Ao rodar o ambiente totalmente simulado após testes reais com os IoTs, verifique os IDs nos simuladores eles podem está diferentes.<br>
++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
MAESTRO.zip --> ORQUESTRADOR PURO PARA RODAR COM DEMAIS DISPOSITOS EXTERNOS<br>
MAESTRO_simulação.zip --> SIMULA SOLICITAÇÕES | GERADOR EXTERNO DE TAREFAS (OPEN CLAW) |APENAS ROBÔS MOBILE E KINOVA<br>
<br>
MAESTRO:<br>
a)Ativa o Kafka;<br>
b)Executa o Servidor (server.py);<br>
c)Executa o action manager (actionmanager.py);<br>
d)A partir deste momento podem ativivar os demais relementos externos;<br> 
e)Caso seja necessário, é possível simular os robôs e 3 agentes IoTs através da pasta /simuladores<br>  
<br>
MAESTRO_Simulação:<br>
a)Ativa o Kafka;<br>
b) Executa o Servidor (server.py);<br>
c) Executa o Action Manager (actionmanager.py);<br>
d) Executa o simulador do Gerador Externo de Tarefas (consumidor_solicitacoes_mobile_kinova.py): localize a parte de objetos no código para indicar os objetos que o Kinova pode pegar.<br>
e) Ative os robôs físicos Mobile e Kinova ou então gere a simulação deles através da pasta /simuladores<br>
f) Execute  o simulador aleatório de solicitações (gerador_solicitacoes_mobile_kinova.py):  localize a parte de objetos no código para indicar os objetos que o Kinova pode pegar.<br>

<br>
ARQUIVOS EXTRAS: [Podem necessitar de edições]<br>
Caso seja necessário, existem arquivos para copiar textos representando solicitações humanas.<br>
Gerador de Soliitações IoT apenas com os atuadores cadastrados até o momento.<br>
Gerador de Tarefas Externos baseados nos 5 agentes simulados.<br>
Existe a possibilidade de executar a solicitação apenas para o Kinova: localize a parte de objetos no código para indicar os objetos que o Kinova pode pegar.

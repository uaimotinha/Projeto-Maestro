// Função para obter o ID a partir da URL taskactions/id
function getTaskActionId() {
    console.log("getTaskActionId called");
    const url = window.location.href;
    const parts = url.split('/');
    const id = parts[parts.length - 1];
    return fetch(`taskactions/id`)
        .then(response => response.text())
        .then(data => {
            const taskId = parseInt(data, 10);
            console.log("Task ID fetched:", taskId);
            return taskId; // Converte o texto retornado para inteiro
        })
        .catch(error => {
            console.error('Erro ao buscar ID da URL taskactions:', error);
            return null;
        });
}

// Função para carregar e exibir os dados das ações
function carregarAcoes(taskActionId) {
    fetch('actions')
    .then(response => response.json())
    .then(data => {
        const actions = data.addactions || ''; // Supondo que a chave seja 'addactions'
        const container = document.getElementById('actions-container');
        container.innerHTML = '';

        if (actions.trim() === '') {
            return; // Se os dados estiverem vazios, não fazer mais nada
        }

        // Criação do cabeçalho da tabela
        const table = document.createElement('table');
        const thead = document.createElement('thead');
        const tbody = document.createElement('tbody');
        const headerRow = `
            <tr>
                <th>ID Task</th>
                <th>Action</th>
                <th>Assigned Agent</th>
                <th>Target or Task Content</th>
            </tr>
        `;
        thead.innerHTML = headerRow;
        table.appendChild(thead);
        table.appendChild(tbody);
        container.appendChild(table);

        // Processa a string de ações
        const actionLines = actions.split('\n');
        let id = 1;

        actionLines.forEach(line => {
            const actionMatch = line.match(/^(\w+)\(([^,]+),\s*([^)]+)\)$/);
            if (actionMatch) {
                const action = actionMatch[1];
                const assignedAgent = actionMatch[2];
                const targetOrTaskContent = actionMatch[3];

                const row = document.createElement('tr');
                row.innerHTML = `
                    <td>${id}</td>
                    <td>${action}</td>
                    <td>${assignedAgent}</td>
                    <td>${targetOrTaskContent}</td>
                `;

                // Verifica se o ID da linha corresponde ao ID obtido da URL taskactions
                if (id == taskActionId) {
                    row.classList.add('highlight');
                }

                tbody.appendChild(row);
                id++;
            }
        });
    })
    .catch(error => console.error('Erro ao carregar ações:', error));
}


// Função para carregar e exibir os dados do raciocínio
function carregarRaciocinio() {
    fetch('reasoning')
        .then(response => response.json())
        .then(data => {
            console.log("Data fetched from reasoning endpoint:", data);
            const reasoning = data.addreasoning || ''; // Supondo que a chave seja 'addreasoning'
            const container = document.getElementById('raciocinio');
            container.innerHTML = '';

            if (reasoning.trim() === '') {
                return; // Se os dados estiverem vazios, não fazer mais nada
            }

            // Criação da tabela e seu cabeçalho
            const table = document.createElement('table');
            const thead = document.createElement('thead');
            const tbody = document.createElement('tbody');
            const headerRow = `
                <tr>
                    <th>ID</th>
                    <th>Action</th>
                    <th>Assigned Agent</th>
                    <th>Target or Task Content</th>
                    <th>Verification</th>
                </tr>
            `;
            thead.innerHTML = headerRow;
            table.appendChild(thead);
            table.appendChild(tbody);
            container.appendChild(table);

            // Processamento dos dados do raciocínio
            const reasoningLines = reasoning.split('\n');
            let idCounter = 1; // Contador para o ID das linhas

            // Arrays para armazenar linhas de "do" e outras ações
            const doLines = [];
            const otherLines = [];

            reasoningLines.forEach((line, index) => {
                if (line.trim() === '') {
                    return; // Ignora linhas em branco
                }

                // Verifica primeiro se a linha corresponde ao padrão do "do"
                const doParts = line.match(/^do\(\"([^"]+)\",\s*\"([^"]+)\",\s*\"([^"]+)\",\s*\"([^"]+)\"\)$/);
                if (doParts && doParts.length === 5) {
                    const action = 'do'; // Definindo explicitamente como 'do'
                    const assignedAgent = doParts[1];
                    const targetOrTaskContent = `${doParts[2]}, ${doParts[3]}`;
                    const verification = doParts[4];

                    // Adiciona à lista de linhas "do"
                    doLines.push({ id: idCounter, action, assignedAgent, targetOrTaskContent, verification });

                    // Incrementa o contador de ID
                    idCounter++;
                } else {
                    // Se não for uma linha de "do", verifica o padrão geral
                    const reasoningMatch = line.match(/^(\w+)\(\"([^"]+)\",\s*\"([^"]+)\",\s*\"([^"]+)\"\)$/);
                    if (reasoningMatch) {
                        const action = reasoningMatch[1];
                        const assignedAgent = reasoningMatch[2];
                        const targetOrTaskContent = reasoningMatch[3];
                        const verification = reasoningMatch[4];

                        // Adiciona à lista de outras linhas
                        otherLines.push({ id: idCounter, action, assignedAgent, targetOrTaskContent, verification });

                        // Incrementa o contador de ID
                        idCounter++;
                    } else {
                        console.warn(`Ignoring invalid reasoning line at index ${index}: ${line}`);
                    }
                }
            });

            // Concatena todas as linhas na ordem desejada ('do' primeiro)
            const allLines = [...doLines, ...otherLines];

            // Ordena o array allLines com base no ID crescente
            allLines.sort((a, b) => a.id - b.id);

            // Cria as linhas na tabela com base na ordem do ID
            allLines.forEach(lineData => {
                const { id, action, assignedAgent, targetOrTaskContent, verification } = lineData;

                // Cria a linha na tabela
                const row = document.createElement('tr');
                row.innerHTML = `
                    <td>${id}</td>
                    <td>${action}</td>
                    <td>${assignedAgent}</td>
                    <td>${targetOrTaskContent}</td>
                    <td>${verification}</td>
                `;
                // Aplica a classe de destaque com base no conteúdo da coluna "Verification"
                if (verification === 'true') {
                    row.classList.add('highlight-true');
                } else {
                    row.classList.add('highlight-false');
                }
                tbody.appendChild(row);
            });

            // Atualiza o blink após carregar o raciocínio
            atualizarBlink();
        })
        .catch(error => console.error('Erro ao carregar raciocínio:', error));
}


// Função para atualizar o estado do blink com base nas verificações
function atualizarBlink() {
    const performingReasoningText = document.getElementById('blinker-status');
    if (performingReasoningText) {
        const linhasVerificacao = document.querySelectorAll('#raciocinio tbody tr');
        let todasTrue = true;

        linhasVerificacao.forEach((linha) => {
            if (!linha.classList.contains('highlight-true')) {
                todasTrue = false;
            }
        });

        if (todasTrue) {
            performingReasoningText.style.color = 'blue'; // Define a cor azul
            performingReasoningText.classList.remove('blinker'); // Remove a classe do blink
        } else {
            performingReasoningText.style.color = 'red'; // Define a cor vermelha
            performingReasoningText.classList.add('blinker'); // Adiciona a classe para o blink
        }
    }
}

// Função para carregar a tabela de Gummy Bears
function carregarTabelaGummyBears(gummyBears) {
    const gummyBearContainer = document.getElementById('gummy');
    gummyBearContainer.innerHTML = ''; // Limpa o conteúdo anterior, se houver

    const gummyBearTable = document.createElement('table');
    gummyBearTable.classList.add('gummy-bear-table'); // Adiciona classe para estilização

    // Criação da linha inicial com título
    const gummyBearTitleRow = `
        <tr>
            <td colspan="2"><center><strong>Gummy Bear</strong></center></td>
        </tr>
    `;

    // Criação do cabeçalho da tabela
    const gummyBearHeaderRow = `
        <tr>
            <th>Color</th>
            <th>Dispenser Number</th>
        </tr>
    `;
    const gummyBearTbody = document.createElement('tbody');
    gummyBearTbody.innerHTML = gummyBearTitleRow + gummyBearHeaderRow;

    // Tentar converter a string JSON em um array de objetos
    try {
        // O formato original estava incorreto, vamos consertar o JSON
        const correctedData = `[${gummyBears.message}]`; // Corrige o formato para um array
        const parsedData = JSON.parse(correctedData); // Converte o texto JSON para objeto JavaScript

        if (parsedData.length === 0) {
            return; // Se os dados estiverem vazios, não fazer mais nada
        }

        // Preenche a tabela de Gummy Bears com os dados do array
        parsedData.forEach(gummyBear => {
            // Verifica se a cor é "yellow", "red" ou "green" para criar a linha na tabela e se presence é true e number for 1, 2 ou 3
            if (
                ['yellow', 'red', 'green'].includes(gummyBear.Color.toLowerCase()) &&
                gummyBear.Presence === true &&
                [1, 2, 3].includes(gummyBear.Number)
            ) {
                const gummyBearRow = document.createElement('tr');
                gummyBearRow.style.backgroundColor = gummyBear.Color.toLowerCase(); // Define a cor de fundo da linha
                gummyBearRow.innerHTML = `
                    <td><strong>${gummyBear.Color}</strong></td>
                    <td><strong>${gummyBear.Number}</strong></td>
                `;
                gummyBearTbody.appendChild(gummyBearRow);
            }
        });
    } catch (error) {
        console.error('Erro ao converter o texto JSON:', error);
    }

    gummyBearTable.appendChild(gummyBearTbody);
    gummyBearContainer.appendChild(gummyBearTable);
}

// Função para obter os dados do arquivo 'message' e atualizar a tabela de Gummy Bears
function atualizarTabelaGummyBears() {
    // Adiciona um timestamp para evitar o cache
    const timestamp = new Date().getTime();
    fetch(`message?timestamp=${timestamp}`)
        .then(response => {
            if (!response.ok) {
                throw new Error('Network response was not ok');
            }
            return response.json(); // Usa response.json() para converter diretamente para objeto JavaScript
        })
        .then(data => {
            // Limpa o conteúdo da tabela apenas se os dados estiverem vazios
            const gummyBearContainer = document.getElementById('gummy');
            if (Object.keys(data).length === 0 && data.constructor === Object) {
                gummyBearContainer.innerHTML = '';
                return;
            }

            try {
                // Chamar a função para carregar a tabela de Gummy Bears
                carregarTabelaGummyBears(data);
            } catch (error) {
                console.error('Erro ao carregar a tabela de Gummy Bears:', error);
            }
        })
        .catch(error => {
            console.error('Erro ao obter o conteúdo da URL "message":', error);
        });
}

// Função para apresentar os dados da visão do aruco
function ArucoData() {
    // Adiciona um timestamp para evitar o cache
    const timestamp = new Date().getTime();
    fetch(`aruco?timestamp=${timestamp}`)
        .then(response => {
            if (!response.ok) {
                throw new Error('Network response was not ok');
            }
            return response.json(); // Retorna a promessa com os dados JSON
        })
        .then(data => {
            // Limpa o conteúdo da div apenas se os dados estiverem vazios
            const arucoDiv = document.getElementById('aruco');
            if (!data.aruco || data.aruco.length === 0) {
                arucoDiv.innerHTML = '';
                console.warn('Dados "aruco" não encontrados ou vazios no JSON.');
                return;
            }

            // Limpa o conteúdo anterior da div
            arucoDiv.innerHTML = '';

            // Itera sobre cada item no array "aruco"
            data.aruco.forEach(arucoInfo => {
                const name = arucoInfo.name;
                const pose = arucoInfo.pose;

                // Cria um parágrafo para cada item e adiciona à div
                const p = document.createElement('p');
                p.textContent = `Agent ${name} in pose [${pose.join(', ')}]`;
                arucoDiv.appendChild(p);
            });
        })
        .catch(error => {
            console.error('Erro ao buscar ou processar os dados:', error);
        });
}
// Função para inicializar as ações na página carregada
function inicializarPagina() {
    console.log("Inicialização da página chamada");
    // Chama a função para obter o ID da tarefa a partir da URL
    getTaskActionId().then(taskActionId => {
        if (taskActionId !== null) {
            // Carrega as ações com base no ID da tarefa obtido
            carregarAcoes(taskActionId);
        } else {
            carregarAcoes(); // Carrega as ações sem ID da tarefa
        }
    });

    // Carrega o raciocínio na inicialização da página
    carregarRaciocinio();
    // Atualiza a tabela de Gummy Bears na inicialização da página
    atualizarTabelaGummyBears();
    //Carrega dados Aruco
    ArucoData();
}

// Chama a função de inicialização da página assim que o DOM estiver pronto
document.addEventListener('DOMContentLoaded', inicializarPagina);

// Chama a função para atualizar a página a cada 3 segundos
setInterval(function() {
    // Chama a função para obter o ID da tarefa a partir da URL
    getTaskActionId().then(taskActionId => {
        if (taskActionId !== null) {
            carregarAcoes(taskActionId); // Atualiza as ações com o novo ID da tarefa
        } else {
            carregarAcoes(); // Atualiza as ações sem ID da tarefa
        }
    });

    // Chama para carregar o raciocínio
    carregarRaciocinio();
    // Chama para atualizar a tabela de Gummy Bears
    atualizarTabelaGummyBears();
    //chama Visão do Aurco
    ArucoData();
}, 3000);

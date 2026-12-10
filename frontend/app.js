// =============================================================================
// Frontend do e-commerce distribuído
// Conversa apenas com o MS Principal (API Gateway) via GraphQL (/query):
// queries e mutations para consultas e comandos, e subscriptions WebSocket
// (ordersInfo e saleInterest) para acompanhar pedidos e promoções em tempo real.
// =============================================================================

// Endereço do API Gateway. Padrão: docker-compose (porta 80).
// Para outro endereço, abra a página com ?api=http://localhost:8080
const API_URL = (new URLSearchParams(location.search).get("api") || "http://localhost:8080").replace(/\/+$/, "");

// Documentos GraphQL usados pela página (nomes de campo exatamente como no schema)
const QUERY_PRODUTOS = `query { products { UUID Name Price Quantity } }`;
const QUERY_PEDIDOS = `query { orders { UUID Status CheckoutUrl Products { UUID Name Price Quantity } } }`;
const MUTACAO_CRIAR_PEDIDO = `mutation CriarPedido($input: CreateOrderRequest!) { createOrder(input: $input) }`;
const MUTACAO_INTERESSE_PROMOCAO = `
  mutation RegistrarInteresse($clientID: String!, $category: String!, $isRegistering: Boolean!) {
    RegisterSaleInterest(clientID: $clientID, category: $category, isRegistering: $isRegistering)
  }
`;
const SUBSCRICAO_PEDIDOS = `subscription { ordersInfo { UUID Status CheckoutUrl Products { UUID Name Price Quantity } } }`;
const SUBSCRICAO_PROMOCOES = `subscription { saleInterest { Category } }`;

// Etapas exibidas na linha do tempo de cada pedido (status vindos do backend)
const ETAPAS = [
    { status: "OrderCreated",    rotulo: "Pedido criado" },
    { status: "StockReserved",   rotulo: "Estoque confirmado" },
    { status: "PaymentApproved", rotulo: "Pagamento aprovado" },
    { status: "OrderSent",       rotulo: "Pedido enviado" },
];

// Status de falha e a etapa (índice em ETAPAS) em que o pedido parou
const FALHAS = {
    OutOfStock:    { etapa: 1, rotulo: "Sem estoque" },
    PaymentDenied: { etapa: 2, rotulo: "Pagamento recusado" },
};

const MENSAGENS = {
    StockReserved:   "Estoque confirmado! Abrindo o pagamento…",
    PaymentApproved: "Pagamento aprovado.",
    OrderSent:       "Pedido enviado!",
    OutOfStock:      "Pedido cancelado: produto sem estoque.",
    PaymentDenied:   "Pagamento recusado. Pedido cancelado.",
};

const estado = {
    clientId: carregarOuCriarClientId(), // UUID único deste navegador para inscrições de promoções
    produtos: [],                        // catálogo vindo da query products
    carrinho: new Map(),                 // uuid do produto -> quantidade
    pedidos: new Map(),                  // uuid do pedido -> último OrderInfo recebido
    meusPedidos: carregarMeusPedidos(),  // uuids dos pedidos feitos neste navegador
    promocoes: [],                       // notificações de promoção recebidas em tempo real
    abasPagamento: new Map(),            // uuid do pedido -> aba aberta aguardando a URL de checkout
    socket: null,                        // conexão WebSocket da subscription atual
    reconexoes: 0,                       // tentativas seguidas de reconexão (controla a espera)
    temporizadorReconexao: null,
};

// -----------------------------------------------------------------------------
// Utilitários
// -----------------------------------------------------------------------------
const $ = (seletor) => document.querySelector(seletor);

const formatarPreco = (valor) =>
    valor.toLocaleString("pt-BR", { style: "currency", currency: "BRL" });

function escaparHtml(texto) {
    const div = document.createElement("div");
    div.textContent = texto;
    return div.innerHTML;
}

const MAX_AVISOS = 3;

function avisar(mensagem, tipo = "sucesso") {
    const toast = document.createElement("div");
    toast.className = `toast ${tipo}`;
    toast.textContent = mensagem;
    $("#toasts").append(toast);
    setTimeout(() => toast.remove(), 4000);

    // mantém só os avisos mais recentes na tela
    const avisos = $("#toasts").children;
    while (avisos.length > MAX_AVISOS) avisos[0].remove();
}

function gerarUuid() {
    if (crypto && typeof crypto.randomUUID === "function") {
        return crypto.randomUUID();
    }
    return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
        const r = (Math.random() * 16) | 0;
        const v = c === "x" ? r : (r & 0x3) | 0x8;
        return v.toString(16);
    });
}

function carregarOuCriarClientId() {
    try {
        let id = localStorage.getItem("clientId");
        if (!id) {
            id = gerarUuid();
            localStorage.setItem("clientId", id);
        }
        return id;
    } catch {
        return gerarUuid();
    }
}

function carregarMeusPedidos() {
    try {
        return JSON.parse(localStorage.getItem("meusPedidos")) || [];
    } catch {
        return [];
    }
}

function salvarMeusPedidos() {
    try {
        localStorage.setItem("meusPedidos", JSON.stringify(estado.meusPedidos));
    } catch { /* sem localStorage: os pedidos valem só para esta sessão */ }
}

// -----------------------------------------------------------------------------
// GraphQL — consultas e comandos em POST /query
// -----------------------------------------------------------------------------
async function graphql(consulta, variaveis) {
    const resposta = await fetch(`${API_URL}/query`, {
        method: "POST",
        headers: {
            "Content-Type": "application/json",
        },
        body: JSON.stringify({ query: consulta, variables: variaveis }),
    });
    if (!resposta.ok) throw new Error(`GraphQL respondeu ${resposta.status}`);
    const corpo = await resposta.json();
    if (corpo.errors && corpo.errors.length > 0) throw new Error(corpo.errors[0].message);
    return corpo.data;
}

// -----------------------------------------------------------------------------
// Navegação entre as abas (#catalogo, #pedidos, #promocoes)
// -----------------------------------------------------------------------------
function mostrarPagina() {
    const atual = location.hash.slice(1) || "catalogo";
    document.querySelectorAll(".pagina").forEach((secao) => {
        secao.hidden = secao.id !== atual;
    });
    document.querySelectorAll("nav a").forEach((link) => {
        link.classList.toggle("ativo", link.getAttribute("href") === `#${atual}`);
    });
}

// -----------------------------------------------------------------------------
// Catálogo — query products
// -----------------------------------------------------------------------------
async function carregarProdutos() {
    try {
        const dados = await graphql(QUERY_PRODUTOS);
        estado.produtos = dados.products || [];
        estado.produtos.sort((a, b) => a.Name.localeCompare(b.Name));
        renderizarProdutos();
        renderizarCarrinho();
    } catch (erro) {
        $("#produtos").innerHTML = `<p class="vazio">Não foi possível carregar o catálogo (${escaparHtml(erro.message)}).</p>`;
    }
}

function renderizarProdutos() {
    $("#produtos").innerHTML = estado.produtos.map((produto) => `
        <article class="produto">
            <h3>${escaparHtml(produto.Name)}</h3>
            <span class="preco">${formatarPreco(produto.Price)}</span>
            <span class="estoque">${produto.Quantity > 0 ? `${produto.Quantity} em estoque` : "Esgotado"}</span>
            <button class="btn" data-adicionar="${produto.UUID}" ${produto.Quantity > 0 ? "" : "disabled"}>
                Adicionar ao carrinho
            </button>
        </article>
    `).join("");
}

// -----------------------------------------------------------------------------
// Carrinho e criação do pedido — mutation createOrder
// -----------------------------------------------------------------------------
function alterarCarrinho(uuid, delta) {
    const produto = estado.produtos.find((p) => p.UUID === uuid);
    const quantidade = (estado.carrinho.get(uuid) || 0) + delta;

    if (quantidade <= 0) estado.carrinho.delete(uuid);
    else estado.carrinho.set(uuid, Math.min(quantidade, produto ? produto.Quantity : quantidade));

    renderizarCarrinho();
}

function renderizarCarrinho() {
    let total = 0;
    const itens = [...estado.carrinho].map(([uuid, quantidade]) => {
        const produto = estado.produtos.find((p) => p.UUID === uuid);
        if (!produto) return "";
        total += produto.Price * quantidade;
        return `
            <li>
                <span>${escaparHtml(produto.Name)}</span>
                <span class="carrinho-qtd">
                    <button class="btn btn-secundario btn-pequeno" data-diminuir="${uuid}">−</button>
                    ${quantidade}
                    <button class="btn btn-secundario btn-pequeno" data-aumentar="${uuid}">+</button>
                </span>
            </li>`;
    });

    $("#carrinho-itens").innerHTML = itens.join("") || `<li class="vazio">Carrinho vazio</li>`;
    $("#carrinho-total").textContent = formatarPreco(total);
    $("#btn-finalizar").disabled = estado.carrinho.size === 0;
}

async function finalizarPedido() {
    // A aba é aberta já no clique (senão o navegador bloqueia o pop-up) e recebe
    // a URL do Mock de Pagamento quando o CheckoutUrl chegar pela subscription.
    const aba = window.open("", "_blank");
    if (aba) aba.document.write("<title>Pagamento</title><p style='font-family:sans-serif'>Aguardando o link de pagamento…</p>");

    // o input CreateOrderRequest espera { products: [{ ProductId, Quantity }] }
    const produtos = [...estado.carrinho].map(([uuid, quantidade]) => ({ ProductId: uuid, Quantity: quantidade }));

    try {
        // a mutation devolve apenas o UUID; o pedido completo chega pela subscription
        const dados = await graphql(MUTACAO_CRIAR_PEDIDO, { input: { products: produtos } });
        const pedidoId = dados.createOrder;

        estado.meusPedidos.unshift(pedidoId);
        salvarMeusPedidos();
        if (aba) estado.abasPagamento.set(pedidoId, aba);

        estado.carrinho.clear();
        renderizarCarrinho();
        avisar("Pedido criado! Acompanhe o status em Pedidos.");
        location.hash = "#pedidos";

        // busca o estado atual dos pedidos para exibir o novo na hora;
        // as próximas atualizações vêm pela subscription
        carregarPedidos();
    } catch (erro) {
        if (aba) aba.close();
        avisar(`Falha ao criar o pedido: ${erro.message}`, "erro");
    }
}

// -----------------------------------------------------------------------------
// Subscriptions em tempo real (WebSocket /query — protocolo graphql-transport-ws)
// Mantém duas operações multiplexadas no mesmo socket:
//   - "pedidos":   ordersInfo
//   - "promocoes": saleInterest (associado ao clientId enviado no connection_init)
// -----------------------------------------------------------------------------
const SUBSCRICAO_PEDIDOS_ID = "pedidos";
const SUBSCRICAO_PROMOCOES_ID = "promocoes";

function enviarMensagem(mensagem) {
    if (estado.socket && estado.socket.readyState === WebSocket.OPEN) {
        estado.socket.send(JSON.stringify(mensagem));
    }
}

function conectarSubscricao() {
    clearTimeout(estado.temporizadorReconexao);

    if (estado.socket) {
        estado.socket.onclose = null;
        estado.socket.close();
    }
    estado.socket = null;

    definirConexao("Conectando…", "");
    const url = API_URL.replace(/^http/, "ws") + "/query";
    let socket;
    try {
        socket = new WebSocket(url, "graphql-transport-ws");
    } catch {
        definirConexao("Reconectando…", "offline");
        agendarReconexao();
        return;
    }
    estado.socket = socket;

    socket.onopen = () => {
        // Envia clientId no payload de inicialização para o backend associar a sessão WS
        enviarMensagem({
            type: "connection_init",
            payload: { clientId: estado.clientId },
        });
    };
    socket.onmessage = (evento) => receberMensagem(JSON.parse(evento.data));
    socket.onclose = () => {
        if (estado.socket !== socket) return;
        estado.socket = null;
        definirConexao("Reconectando…", "offline");
        agendarReconexao();
    };
}

function agendarReconexao() {
    estado.reconexoes += 1;
    const espera = Math.min(1000 * 2 ** (estado.reconexoes - 1), 10000);
    estado.temporizadorReconexao = setTimeout(conectarSubscricao, espera);
}

function receberMensagem(mensagem) {
    switch (mensagem.type) {
        case "connection_ack":
            estado.reconexoes = 0;
            definirConexao("Tempo real ativo", "online");
            enviarMensagem({
                id: SUBSCRICAO_PEDIDOS_ID,
                type: "subscribe",
                payload: { query: SUBSCRICAO_PEDIDOS },
            });
            enviarMensagem({
                id: SUBSCRICAO_PROMOCOES_ID,
                type: "subscribe",
                payload: { query: SUBSCRICAO_PROMOCOES },
            });
            break;
        case "next":
            if (mensagem.payload && mensagem.payload.data) {
                if (mensagem.id === SUBSCRICAO_PEDIDOS_ID || mensagem.payload.data.ordersInfo) {
                    receberListaPedidos(mensagem.payload.data.ordersInfo);
                }
                if (mensagem.id === SUBSCRICAO_PROMOCOES_ID || mensagem.payload.data.saleInterest) {
                    receberPromocao(mensagem.payload.data.saleInterest);
                }
            }
            break;
        case "ping":
            enviarMensagem({ type: "pong" });
            break;
        case "error":
            console.error("Erro na subscription:", mensagem.payload);
            break;
        case "complete":
            if (estado.socket) {
                estado.socket.onclose = null;
                estado.socket.close();
            }
            estado.socket = null;
            agendarReconexao();
            break;
    }
}

function receberListaPedidos(pedidos) {
    (pedidos || []).forEach(receberPedido);
}

function definirConexao(texto, classe) {
    const indicador = $("#conexao");
    indicador.textContent = texto;
    indicador.className = classe ? `conexao ${classe}` : "conexao";
}

async function carregarPedidos() {
    try {
        const dados = await graphql(QUERY_PEDIDOS);
        receberListaPedidos(dados.orders);
    } catch { /* sem estado extra: a subscription cobre as atualizações */ }
}

function receberPedido(pedido) {
    const anterior = estado.pedidos.get(pedido.UUID);
    estado.pedidos.set(pedido.UUID, pedido);

    if (!estado.meusPedidos.includes(pedido.UUID)) return;

    if (anterior && anterior.Status !== pedido.Status && MENSAGENS[pedido.Status]) {
        avisar(MENSAGENS[pedido.Status], FALHAS[pedido.Status] ? "erro" : "sucesso");
    }

    if (anterior && anterior.Status !== pedido.Status && pedido.Status !== "OrderCreated") {
        carregarProdutos();
    }

    encaminharAbaPagamento(pedido);
    renderizarPedidos();
}

function encaminharAbaPagamento(pedido) {
    const aba = estado.abasPagamento.get(pedido.UUID);
    if (!aba) return;

    if (pedido.CheckoutUrl) {
        aba.location.href = pedido.CheckoutUrl;
        estado.abasPagamento.delete(pedido.UUID);
    } else if (FALHAS[pedido.Status]) {
        aba.close();
        estado.abasPagamento.delete(pedido.UUID);
    }
}

function renderizarPedidos() {
    const pedidos = estado.meusPedidos.map((uuid) => estado.pedidos.get(uuid)).filter(Boolean);

    const contador = $("#contador-pedidos");
    contador.hidden = pedidos.length === 0;
    contador.textContent = pedidos.length;

    if (pedidos.length === 0) {
        $("#lista-pedidos").innerHTML = `<p class="vazio">Nenhum pedido feito neste navegador ainda.</p>`;
        return;
    }
    $("#lista-pedidos").innerHTML = pedidos.map(renderizarPedido).join("");
}

function renderizarPedido(pedido) {
    const falha = FALHAS[pedido.Status];
    const etapaAtual = falha ? falha.etapa - 1 : ETAPAS.findIndex((e) => e.status === pedido.Status);

    const etapas = ETAPAS.map((etapa, i) => {
        if (falha && i === falha.etapa) return `<li class="falhou">${falha.rotulo}</li>`;
        return `<li class="${i <= etapaAtual ? "feita" : ""}">${etapa.rotulo}</li>`;
    }).join("");

    const itens = (pedido.Products || [])
        .map((p) => `${p.Quantity}× ${escaparHtml(p.Name)}`)
        .join(" · ");
    const total = (pedido.Products || []).reduce((soma, p) => soma + p.Price * p.Quantity, 0);

    let selo = `<span class="selo">Em andamento</span>`;
    if (falha) selo = `<span class="selo erro">${falha.rotulo}</span>`;
    if (pedido.Status === "OrderSent") selo = `<span class="selo sucesso">Concluído</span>`;

    const botaoPagamento = pedido.CheckoutUrl && pedido.Status === "StockReserved"
        ? `<a class="btn" href="${escaparHtml(pedido.CheckoutUrl)}" target="_blank">Ir para o pagamento</a>`
        : "";

    return `
        <article class="secao-bloco pedido">
            <div class="pedido-cabecalho">
                <h3>Pedido <span class="pedido-id">${pedido.UUID.slice(0, 8)}</span></h3>
                ${selo}
            </div>
            <p class="pedido-itens">${itens} — <strong>${formatarPreco(total)}</strong></p>
            <ol class="etapas">${etapas}</ol>
            ${botaoPagamento}
        </article>`;
}

// -----------------------------------------------------------------------------
// Promoções — inscrição por clientId (UUID) e exibição em tempo real
// -----------------------------------------------------------------------------
async function alterarInteresse(evento, inscrever) {
    evento.preventDefault();

    const categorias = [...document.querySelectorAll("input[name=categoria]:checked")].map((c) => c.value);
    if (categorias.length === 0) {
        avisar("Selecione ao menos uma categoria.", "erro");
        return;
    }

    try {
        await Promise.all(categorias.map((category) =>
            graphql(MUTACAO_INTERESSE_PROMOCAO, {
                clientID: estado.clientId,
                category,
                isRegistering: inscrever,
            })
        ));
        const lista = categorias.join(", ");
        avisar(inscrever
            ? `Inscrito nas promoções das categorias: ${lista}.`
            : `Interesse cancelado nas categorias: ${lista}.`);
    } catch (erro) {
        avisar(`Não foi possível atualizar o interesse: ${erro.message}`, "erro");
    }
}

function receberPromocao(promocao) {
    if (!promocao || !promocao.Category) return;

    const item = {
        id: gerarUuid(),
        category: promocao.Category,
        recebidaEm: new Date().toLocaleTimeString("pt-BR", {
            hour: "2-digit",
            minute: "2-digit",
            second: "2-digit",
        }),
    };

    estado.promocoes.unshift(item);
    avisar(`Promoção ativa na Categoria ${item.category}!`);
    renderizarPromocoes();
}

function renderizarPromocoes() {
    const contador = $("#contador-promocoes");
    contador.hidden = estado.promocoes.length === 0;
    contador.textContent = estado.promocoes.length;

    if (estado.promocoes.length === 0) {
        $("#lista-promocoes").innerHTML = `<p class="vazio">Nenhuma promoção recebida ainda. Inscreva-se em uma categoria ao lado.</p>`;
        return;
    }

    $("#lista-promocoes").innerHTML = estado.promocoes.map((promo) => `
        <div class="promocao-item">
            <div>
                <span class="selo sucesso">Categoria ${escaparHtml(promo.category)}</span>
                <strong>Promoção em andamento!</strong>
            </div>
            <span class="promocao-hora">${escaparHtml(promo.recebidaEm)}</span>
        </div>
    `).join("");
}

// -----------------------------------------------------------------------------
// Inicialização
// -----------------------------------------------------------------------------
document.addEventListener("click", (evento) => {
    const { adicionar, aumentar, diminuir } = evento.target.dataset;
    if (adicionar) alterarCarrinho(adicionar, +1);
    if (aumentar) alterarCarrinho(aumentar, +1);
    if (diminuir) alterarCarrinho(diminuir, -1);
});

$("#btn-finalizar").addEventListener("click", finalizarPedido);
$("#form-promocoes").addEventListener("submit", (e) => alterarInteresse(e, true));
$("#btn-cancelar-interesse").addEventListener("click", (e) => alterarInteresse(e, false));
$("#btn-limpar-promocoes").addEventListener("click", () => {
    estado.promocoes = [];
    renderizarPromocoes();
});
window.addEventListener("hashchange", mostrarPagina);

$("#cliente-uuid").textContent = estado.clientId;
mostrarPagina();
renderizarCarrinho();
renderizarPedidos();
renderizarPromocoes();
carregarProdutos();
conectarSubscricao();

import os
import re
import threading
import time
from flask import Flask, jsonify, request
from flask_socketio import SocketIO, emit, join_room

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", os.urandom(32))

socketio = SocketIO(
    app,
    cors_allowed_origins="*",
    async_mode="threading",
    ping_interval=20,
    ping_timeout=15,
    max_http_buffer_size=1024 * 1024,  # 1 MB por frame cifrado
)

_REGEX_SALA = re.compile(r"[0-9a-f]{64}")
_REGEX_ID_CAM = re.compile(r"[A-Za-z0-9_.:-]{1,64}")
_REGEX_ACAO = re.compile(r"[a-z_]{1,32}")
_ACOES_STREAM = ("iniciar_stream", "parar_stream")

_lock = threading.Lock()

# sid -> {"sala": str, "papel": "cerebro"|"sentinela", "id_cam": str, "nome": str}
_clientes = {}

# sala -> bool (True apenas quando um Cérebro pediu explicitamente iniciar_stream)
_stream_ativo = {}

# (sala, id_cam) -> {"frame": bytes | None, "enviando": bool}
_buffer_frames = {}


def _texto(valor):
    return valor.strip() if isinstance(valor, str) else ""


def _sids_por_papel(sala, papel):
    # Chamar sempre com _lock adquirido
    return [
        sid
        for sid, cli in _clientes.items()
        if cli["sala"] == sala and cli["papel"] == papel
    ]


@app.route("/", methods=["GET"])
def saude():
    return jsonify({"servico": "FERROlho Relay", "status": "online", "ts": int(time.time())}), 200


@socketio.on("connect")
def ao_ligar(auth=None):
    dados = auth if isinstance(auth, dict) else {}
    sala = (_texto(dados.get("sala")) or _texto(request.headers.get("X-Ferrolho-Sala"))).lower()
    papel = (_texto(dados.get("papel")) or _texto(request.headers.get("X-Ferrolho-Papel"))).lower()
    id_cam = (
        _texto(dados.get("id_cam"))
        or _texto(request.headers.get("X-Ferrolho-Cam-Id"))
        or request.sid
    )
    nome = (
        _texto(dados.get("nome")) or _texto(request.headers.get("X-Ferrolho-Nome")) or "Sentinela"
    )[:40]

    # Ponto 3: exige sala derivada (HMAC-SHA256 hex de 64 chars), papel e id válidos
    if (
        not _REGEX_SALA.fullmatch(sala)
        or papel not in ("cerebro", "sentinela")
        or not _REGEX_ID_CAM.fullmatch(id_cam)
    ):
        return False

    join_room(sala)
    with _lock:
        _clientes[request.sid] = {
            "sala": sala,
            "papel": papel,
            "id_cam": id_cam,
            "nome": nome,
        }
        cerebros = _sids_por_papel(sala, "cerebro")
        sentinelas_online = [
            {"id": c["id_cam"], "nome": c["nome"], "online": True}
            for c in _clientes.values()
            if c["sala"] == sala and c["papel"] == "sentinela"
        ]
        stream_ligado = bool(_stream_ativo.get(sala, False) and cerebros)

    if papel == "sentinela":
        # Avisa apenas os Cérebros da sala
        for sid_c in cerebros:
            emit(
                "sentinela_estado_relay",
                {"id": id_cam, "nome": nome, "online": True},
                to=sid_c,
            )
        # Ponto 2: informa logo a Sentinela se deve transmitir ou ficar em silêncio
        emit(
            "comando_hardware",
            {"acao": "iniciar_stream" if stream_ligado else "parar_stream"},
            to=request.sid,
        )
    else:
        # Cérebro acabou de ligar: recebe a lista das Sentinelas já conectadas
        for s in sentinelas_online:
            emit("sentinela_estado_relay", s, to=request.sid)


@socketio.on("disconnect")
def ao_desligar():
    with _lock:
        info = _clientes.pop(request.sid, None)
        if not info:
            return
        sala = info["sala"]
        cerebros_restantes = _sids_por_papel(sala, "cerebro")
        sentinelas_restantes = _sids_por_papel(sala, "sentinela")
        # Se a mesma câmara já reconectou (sessão antiga a expirar), não a marcar offline
        cam_ainda_online = any(
            _clientes[s]["id_cam"] == info["id_cam"] for s in sentinelas_restantes
        )

        if info["papel"] == "sentinela":
            if not cam_ainda_online:
                _buffer_frames.pop((sala, info["id_cam"]), None)
        elif not cerebros_restantes:
            # Ponto 2: último Cérebro saiu -> pára o stream para poupar dados móveis
            _stream_ativo.pop(sala, None)
            for chave in [k for k in _buffer_frames if k[0] == sala]:
                _buffer_frames.pop(chave, None)

    if info["papel"] == "sentinela":
        if not cam_ainda_online:
            for sid_c in cerebros_restantes:
                emit(
                    "sentinela_estado_relay",
                    {"id": info["id_cam"], "nome": info["nome"], "online": False},
                    to=sid_c,
                )
    elif not cerebros_restantes:
        for sid_s in sentinelas_restantes:
            emit("comando_hardware", {"acao": "parar_stream"}, to=sid_s)


def _despachar_frames(sala, id_cam):
    """Envia sempre o frame mais recente apenas aos Cérebros, descartando os antigos."""
    chave = (sala, id_cam)
    while True:
        with _lock:
            slot = _buffer_frames.get(chave)
            cerebros = _sids_por_papel(sala, "cerebro")
            ativo = _stream_ativo.get(sala, False)
            if not slot or slot["frame"] is None or not cerebros or not ativo:
                if slot:
                    slot["enviando"] = False
                return
            frame = slot["frame"]
            slot["frame"] = None

        # Ponto 1: entrega apenas aos Cérebros (nunca a outras Sentinelas)
        for sid_c in cerebros:
            socketio.emit(
                "frame_video_relay",
                {"id": id_cam, "frame_bytes": frame},
                to=sid_c,
            )


@socketio.on("frame_video_sentinela")
def reencaminhar_frame(dados):
    if not isinstance(dados, dict):
        return
    frame = dados.get("frame_bytes")
    if not isinstance(frame, (bytes, bytearray)) or not frame:
        return

    with _lock:
        info = _clientes.get(request.sid)
        if not info or info["papel"] != "sentinela":
            return
        sala = info["sala"]
        id_cam = info["id_cam"]

        # Ponto 2: se não há Cérebro a ver, descarta o frame e reforça parar_stream
        if not _stream_ativo.get(sala, False) or not _sids_por_papel(sala, "cerebro"):
            parar = True
            iniciar_worker = False
        else:
            parar = False
            chave = (sala, id_cam)
            slot = _buffer_frames.setdefault(chave, {"frame": None, "enviando": False})
            # Ponto 8: sobrescreve o frame anterior em vez de enfileirar
            slot["frame"] = bytes(frame)
            iniciar_worker = not slot["enviando"]
            if iniciar_worker:
                slot["enviando"] = True

    if parar:
        emit("comando_hardware", {"acao": "parar_stream"}, to=request.sid)
    elif iniciar_worker:
        socketio.start_background_task(_despachar_frames, sala, id_cam)


@socketio.on("comando_hardware")
def reencaminhar_comando(dados):
    if not isinstance(dados, dict):
        return
    acao = dados.get("acao")
    alvo = dados.get("id")
    if not isinstance(acao, str) or not _REGEX_ACAO.fullmatch(acao):
        return
    if alvo is not None and not isinstance(alvo, str):
        return

    # O estado do stream é por sala: iniciar/parar aplica-se a todas as Sentinelas,
    # senão parar uma câmara descartava os frames das restantes.
    if acao in _ACOES_STREAM:
        alvo = None

    with _lock:
        info = _clientes.get(request.sid)
        if not info or info["papel"] != "cerebro":
            return
        sala = info["sala"]
        if acao == "iniciar_stream":
            _stream_ativo[sala] = True
        elif acao == "parar_stream":
            _stream_ativo[sala] = False
            for chave in [k for k in _buffer_frames if k[0] == sala]:
                _buffer_frames.pop(chave, None)
        alvos = [
            sid
            for sid, cli in _clientes.items()
            if cli["sala"] == sala
            and cli["papel"] == "sentinela"
            and (not alvo or cli["id_cam"] == alvo)
        ]

    for sid_s in alvos:
        emit("comando_hardware", {"acao": acao}, to=sid_s)


if __name__ == "__main__":
    porta = int(os.environ.get("PORT", 7860))
    socketio.run(app, host="0.0.0.0", port=porta, allow_unsafe_werkzeug=True)

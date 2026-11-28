import os
import json
import time
import pika
import requests
import psycopg2
from google import genai
from google.genai import types

QUEUE_ANALYZE = "video.analyze"
DLQ_ANALYZE = "video.analyze.dlq"
QUEUE_EMAIL = "email_queue"

# Modelo principal y dos modelos de respaldo en orden de prioridad
MODELOS_GEMINI = [
    "gemini-3.8-flash",
    "gemini-3.5-flash-lite",
    "gemini-3.5-flash",
]

MAX_INTENTOS_POR_MODELO = 3  # 1 intento inicial + 2 reintentos por modelo
TIEMPO_REINTENTO = 9         # Segundos de espera entre reintentos

gemini_client = genai.Client(api_key=os.environ["GEMINI_API_KEY"])


def get_db_connection():
    return psycopg2.connect(
        host="postgres",
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"]
    )


def update_status(video_id, estado, resultado=None):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            if resultado is not None:
                cur.execute(
                    "UPDATE evaluaciones SET estado = %s, resultado = %s::jsonb WHERE id = %s",
                    (estado, json.dumps(resultado), video_id)
                )
            else:
                cur.execute(
                    "UPDATE evaluaciones SET estado = %s WHERE id = %s",
                    (estado, video_id)
                )
        conn.commit()
    finally:
        conn.close()


def analyze_with_gemini(file_path):
    uploaded = gemini_client.files.upload(file=file_path)
    try:
        while uploaded.state.name == "PROCESSING":
            time.sleep(3)
            uploaded = gemini_client.files.get(name=uploaded.name)

        if uploaded.state.name != "ACTIVE":
            raise RuntimeError(f"Gemini no pudo procesar el video: {uploaded.state.name}")

        prompt = (
            "Actúa como un evaluador experto de atención y servicio al cliente. "
            "Analiza este video (de máximo 1 minuto) evaluando la actitud de servicio, "
            "empatía, claridad de voz, contacto visual y lenguaje corporal. "
            "Devuelve tu respuesta ÚNICAMENTE en formato JSON con esta estructura exacta: "
            '{"calificacion_general": 8, "resumen": "...", "fortalezas": ["...", "..."], "aspectos_a_mejorar": ["...", "..."]}'
        )

        ultimo_error = None

        for idx_modelo, modelo in enumerate(MODELOS_GEMINI, start=1):
            print(f"[AI Worker] Usando modelo ({idx_modelo}/{len(MODELOS_GEMINI)}): {modelo}")

            for intento in range(1, MAX_INTENTOS_POR_MODELO + 1):
                try:
                    response = gemini_client.models.generate_content(
                        model=modelo,
                        contents=[uploaded, prompt],
                        config=types.GenerateContentConfig(
                            response_mime_type="application/json",
                            temperature=0.2,
                        ),
                    )
                    return json.loads(response.text)
                except Exception as e:
                    ultimo_error = e
                    msg = str(e)
                    es_503 = "503" in msg or "UNAVAILABLE" in msg
                    es_cuota = "429" in msg or "RESOURCE_EXHAUSTED" in msg

                    if es_503 and intento < MAX_INTENTOS_POR_MODELO:
                        print(
                            f"[AI Worker] 503 con {modelo} en intento "
                            f"{intento}/{MAX_INTENTOS_POR_MODELO}. Reintentando en {TIEMPO_REINTENTO}s..."
                        )
                        time.sleep(TIEMPO_REINTENTO)
                        continue

                    if (es_503 or es_cuota) and idx_modelo < len(MODELOS_GEMINI):
                        print(
                            f"[AI Worker] Modelo {modelo} no disponible o sin cuota "
                            f"({ '503' if es_503 else '429/cuota' }). Pasando al siguiente respaldo..."
                        )
                        break

                    raise

        raise RuntimeError(f"Todos los modelos fallaron. Último error: {ultimo_error}")
    finally:
        try:
            gemini_client.files.delete(name=uploaded.name)
        except Exception:
            pass


def process_message(ch, method, properties, body):
    data = json.loads(body)
    video_id = data["video_id"]
    user_email = data["user_email"]
    presigned_url = data["presigned_url"]
    temp_path = f"/tmp/{data['object_name']}"

    print(f"[AI Worker] Procesando video {video_id} para {user_email}...")
    try:
        update_status(video_id, "PROCESANDO")

        resp = requests.get(presigned_url, timeout=30)
        resp.raise_for_status()
        with open(temp_path, "wb") as f:
            f.write(resp.content)

        evaluacion = analyze_with_gemini(temp_path)
        update_status(video_id, "COMPLETADO", evaluacion)

        email_event = json.dumps({
            "video_id": video_id,
            "user_email": user_email,
            "evaluacion": evaluacion
        })
        ch.basic_publish(
            exchange="",
            routing_key=QUEUE_EMAIL,
            body=email_event,
            properties=pika.BasicProperties(delivery_mode=2)
        )
        print(f"[AI Worker] Video {video_id} completado. Nota: {evaluacion.get('calificacion_general')}/10")
        ch.basic_ack(delivery_tag=method.delivery_tag)

    except Exception as e:
        print(f"[AI Worker] Error procesando {video_id}: {e}")
        update_status(video_id, "ERROR")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
    finally:
        if os.path.exists(temp_path):
            os.remove(temp_path)


def main():
    rabbit_url = f"amqp://{os.environ['RABBITMQ_USER']}:{os.environ['RABBITMQ_PASS']}@rabbitmq:5672"
    params = pika.URLParameters(rabbit_url)
    connection = pika.BlockingConnection(params)
    channel = connection.channel()

    channel.queue_declare(queue=DLQ_ANALYZE, durable=True)
    channel.queue_declare(
        queue=QUEUE_ANALYZE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": DLQ_ANALYZE
        }
    )
    channel.queue_declare(queue=QUEUE_EMAIL, durable=True)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=QUEUE_ANALYZE, on_message_callback=process_message)
    print("[AI Worker] Esperando videos en cola...")
    channel.start_consuming()


if __name__ == "__main__":
    main()
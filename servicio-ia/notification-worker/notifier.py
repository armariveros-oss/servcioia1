import os
import json
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import pika

QUEUE_EMAIL = "email_queue"

def send_email(to_email, video_id, evaluacion):
    nota = evaluacion.get("calificacion_general", "N/A")
    resumen = evaluacion.get("resumen", "")
    fortalezas = "".join(f"<li>{item}</li>" for item in evaluacion.get("fortalezas", []))
    mejoras = "".join(f"<li>{item}</li>" for item in evaluacion.get("aspectos_a_mejorar", []))

    html_body = f"""
    <div style="font-family: Arial, sans-serif; max-width: 600px; margin: auto; border: 1px solid #e0e0e0; border-radius: 8px; padding: 24px;">
      <h2 style="color: #1a73e8;">Resultado de Evaluación de Actitud en el Servicio</h2>
      <p><strong>ID de Evaluación:</strong> {video_id}</p>
      <div style="background: #f1f8ff; padding: 16px; border-radius: 6px; text-align: center; margin: 16px 0;">
        <span style="font-size: 14px; color: #555;">Calificación General</span><br>
        <strong style="font-size: 32px; color: #0d47a1;">{nota} / 10</strong>
      </div>
      <p><strong>Resumen del Evaluador IA:</strong> {resumen}</p>
      <h3 style="color: #2e7d32;">Fortalezas Identificadas</h3>
      <ul>{fortalezas}</ul>
      <h3 style="color: #c62828;">Aspectos a Mejorar</h3>
      <ul>{mejoras}</ul>
    </div>
    """

    msg = MIMEMultipart("alternative")
    msg["Subject"] = f"Resultado Evaluación IA - Calificación: {nota}/10"
    msg["From"] = "evaluador-ia@arquitectura.local"
    msg["To"] = to_email
    msg.attach(MIMEText(html_body, "html"))

    smtp_host = os.environ.get("SMTP_HOST", "mailpit")
    smtp_port = int(os.environ.get("SMTP_PORT", "1025"))
    smtp_user = os.environ.get("SMTP_USER", "")
    smtp_pass = os.environ.get("SMTP_PASS", "")

    with smtplib.SMTP(smtp_host, smtp_port) as server:
        if smtp_user and smtp_pass:
            server.starttls()
            server.login(smtp_user, smtp_pass)
        server.sendmail(msg["From"], [to_email], msg.as_string())

def callback(ch, method, properties, body):
    data = json.loads(body)
    user_email = data["user_email"]
    video_id = data["video_id"]
    evaluacion = data["evaluacion"]

    print(f"[Notification Worker] Enviando correo a {user_email}...")
    try:
        send_email(user_email, video_id, evaluacion)
        print(f"[Notification Worker] Correo enviado exitosamente a {user_email}")
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as e:
        print(f"[Notification Worker] Error enviando correo: {e}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

def main():
    rabbit_url = f"amqp://{os.environ['RABBITMQ_USER']}:{os.environ['RABBITMQ_PASS']}@rabbitmq:5672"
    connection = pika.BlockingConnection(pika.URLParameters(rabbit_url))
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE_EMAIL, durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=QUEUE_EMAIL, on_message_callback=callback)
    print("[Notification Worker] Esperando notificaciones en cola...")
    channel.start_consuming()

if __name__ == "__main__":
    main()
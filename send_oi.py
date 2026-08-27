import os
from pathlib import Path

import discord
from dotenv import load_dotenv

# Sempre carrega o .env da pasta deste script (não do CWD).
ENV_PATH = Path(__file__).resolve().parent / ".env"
load_dotenv(ENV_PATH)

TOKEN = (os.getenv("BLACKHAT_DISCORD_TOKEN") or "").strip()
if not TOKEN:
    raise SystemExit(
        f"Token não encontrado em BLACKHAT_DISCORD_TOKEN.\n"
        f"Esperado em: {ENV_PATH}"
    )

intents = discord.Intents.default()
client = discord.Client(intents=intents)


@client.event
async def on_ready():
    print(f"Conectado como {client.user}")

    channel_id = input("Digite o ID do canal: ").strip()

    try:
        channel = await client.fetch_channel(int(channel_id))
        await channel.send("oi")
        print("Mensagem enviada com sucesso.")
    except Exception as err:
        print(f"Falha ao enviar mensagem: {err}")
    finally:
        await client.close()


client.run(TOKEN)

import azure.functions as func
import datetime
import json
import logging
import requests
from dotenv import load_dotenv
import os
import pandas as pd
from azure.storage.blob import BlobServiceClient
import io
import random

app = func.FunctionApp()

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DOMAIN = os.getenv("DOMAIN")
AZURE_STORAGE_CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
AZURE_STORAGE_CONTAINER_NAME = os.getenv("AZURE_STORAGE_CONTAINER_NAME")
AZURE_STORAGE_ACCOUNT = os.getenv("AZURE_STORAGE_ACCOUNT")

# Function que trabajo Queue events
@app.queue_trigger(
        arg_name="azqueue", 
        queue_name="request",
        connection="QueueAzureWebJobsStorage") 
def QueueTriggerReport(azqueue: func.QueueMessage):
    
    body = azqueue.get_body().decode('utf-8') 
    record = json.loads(body)    
    id = record[0]["id"] 
    update_request(id, "inprogress") 
    logger.info(f"message: {id}") 

    request_info = get_request(id) 
    pokemons = get_pokemons(request_info["type"], request_info["sample_size"]) 

    pokemon_bytes = generate_csv_to_blob(pokemons)
    blob_name = f"poke_report_{id}.csv"
    
    upload_csv_to_blob(blob_name, pokemon_bytes)
    logger.info(f"CSV uploaded to blob storage: {blob_name}")

    complete_url = f"https://{AZURE_STORAGE_ACCOUNT}.blob.core.windows.net/{AZURE_STORAGE_CONTAINER_NAME}/{blob_name}"

    update_request(id, "deliver", complete_url) 

# Función para hacer la actualización del status del id 
def update_request( id: int, status: str, url: str = None ) -> dict:
    
    payload = {
        "status": status,
        "id": id
    }

    if url:
        payload["url"] = url

    # Hace el consumo de la API para actualizar el status
    response = requests.put(f"{DOMAIN}/api/request", json=payload)
    return response.json()


def get_request( id = int ) -> dict:
    
    response = requests.get(f"{DOMAIN}/api/request/{id}")
    return response.json()[0]


def get_pokemons( type: str, sample_size: int) -> dict:
        
    pokeapi_url = f"https://pokeapi.co/api/v2/type/{type}"
    response = requests.get(pokeapi_url, timeout=3000)
    data = response.json()
    pokemon_entries = data.get("pokemon", [])
    #print([p["pokemon"]["name"] for p in pokemon_entries])
    #return [p["pokemon"] for p in pokemon_entries]  

    if sample_size > 0 and len(pokemon_entries) >= sample_size:
        pokemons_sample = random.sample(pokemon_entries, sample_size)
    else:
        pokemons_sample = pokemon_entries

    print(len(pokemons_sample))
    pokemon_info_list = []
    for p in pokemons_sample:
        try:
            response = requests.get(p["pokemon"]["url"], timeout=3000)
            data = response.json()

            stats = {stat['stat']['name']: stat['base_stat'] for stat in data['stats']}    
            abilities = [ability['ability']['name'] for ability in data['abilities'][:3]]

            pokemon_data = {
                "name": data["name"] if data["name"] else "---",
                "url": p["pokemon"]["url"] if p["pokemon"]["url"] else "---",
                "hp": stats.get("hp", "---"),
                "attack": stats.get("attack", "---"),
                "defense": stats.get("defense", "---"),
                "special-attack": stats.get("special-attack", "---"),
                "special-defense": stats.get("special-defense", "---"),
                "speed": stats.get("speed", "---"),
                "abilities": ' | '.join(abilities) if abilities else "---"
            }

            pokemon_info_list.append(pokemon_data)
            
        except Exception as e:

            logger.error(f"Could'n get data by the Pokemon {data['name']}: {str(e)}")
            pokemon_info_list.append({
                'name': data['name'],
                'url': p["pokemon"]["url"],
                'hp': '---',
                'attack': '---',
                'defense': '---',
                'special_attack': '---',
                'special_defense': '---',
                'speed': '---',
                'abilities': '---',
                'height': '---',
                'weight': '---'
            })
    #print([pokemon for pokemon in pokemon_info_list])
    return pokemon_info_list

# Convertir la lista de pokemons a una estructura de datos rectangular
def generate_csv_to_blob(pokemon_list: list) -> bytes:
    
    df = pd.DataFrame(pokemon_list)
    output = io.StringIO() 
    df.to_csv(output, index=False, encoding='utf-8')
    csv_bytes = output.getvalue().encode('utf-8')
    output.close()
    return csv_bytes
    

def upload_csv_to_blob( blob_name: str, csv_data: bytes ):
    
    try:
        blob_service_client = BlobServiceClient.from_connection_string(AZURE_STORAGE_CONNECTION_STRING)
        container_client = blob_service_client.get_container_client(AZURE_STORAGE_CONTAINER_NAME)
        container_client.upload_blob(name=blob_name, data=csv_data, overwrite=True)
        logger.info(f"CSV uploaded to blob storage: {blob_name}")
    except Exception as e:
        logger.error(f"Error uploading CSV to blob: {e}")
        raise
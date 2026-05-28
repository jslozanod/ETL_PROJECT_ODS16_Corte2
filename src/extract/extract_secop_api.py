import os
import requests
import pandas as pd
import yaml


def load_api_config(config_path="config/api_config.yaml"):
    with open(config_path, "r", encoding="utf-8") as file:
        config = yaml.safe_load(file)
    return config["secop_api"]


def extract_secop_api():
    config = load_api_config()

    endpoint = config["endpoint"]
    limit = config["limit"]
    output_path = config["output_path"]

    params = {
        "$limit": limit
    }

    print(f"Consultando API de SECOP II... ({limit} registros)")
    print(f"Endpoint: {endpoint}")

    response = requests.get(endpoint, params=params, timeout=60)

    if response.status_code != 200:
        raise Exception(f"La API respondió con error {response.status_code}")

    data = response.json()

    if not data:
        raise Exception("La API no devolvió datos, puede que el endpoint haya cambiado")

    df = pd.DataFrame(data)

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False, encoding="utf-8-sig")

    print(f"Listo. {len(df)} filas y {len(df.columns)} columnas extraídas")
    print(f"Guardado en: {output_path}")

    return df


if __name__ == "__main__":
    extract_secop_api()
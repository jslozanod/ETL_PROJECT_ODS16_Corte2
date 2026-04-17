from src.extract import extract
from src.transform import transform
from src.load import load_to_dw
import os

def main():
    csv_path = "data/raw/tienda_estado_colombiano.csv"

    print("Extracting...")
    raw = extract(csv_path)

    print("Transforming...")
    dim_tiempo, dim_entidad, dim_proveedor, dim_estado, dim_agregacion, fact_raw = transform(raw)

    # Guardar CSV limpio en data/processed/
    os.makedirs("data/processed", exist_ok=True)
    fact_raw.to_csv("data/processed/tvec_clean.csv", index=False)
    print("Saved clean CSV: data/processed/tvec_clean.csv")

    print("Loading to PostgreSQL...")
    load_to_dw(dim_tiempo, dim_entidad, dim_proveedor, dim_estado, dim_agregacion, fact_raw)

    print("DONE! Data loaded into dw_ODS16")

if __name__ == "__main__":
    main()
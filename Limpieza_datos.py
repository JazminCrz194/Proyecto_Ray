import pandas as pd
import os 
import glob

def limpiar_procesar_por_bloques(carpeta_datos, carpeta_salida_parquet):
    #Crear carpeta de salida
    if not os.path.exists(carpeta_salida_parquet):
        os.makedirs(carpeta_salida_parquet)
        print(f"Carpeta creada para los bloques Parquet: {carpeta_salida_parquet}")

    #Buscar archivos csv
    patron_busqueda = os.path.join(carpeta_datos, "*.csv")
    archivos_csv = glob.glob(patron_busqueda)
    
    if not archivos_csv:
        print("No se encontraron archivos CSV")
        print("Verifica la ruta")
        return
        
    print(f"Archivos encontrados. Procesando {len(archivos_csv)} años")

    # recorrer cada archivo
    for i, ruta_csv in enumerate(archivos_csv, start=1):
        nombre_archivo = os.path.basename(ruta_csv)
        print(f"[{i}/{len(archivos_csv)}] Procesando: {nombre_archivo}")

        try:
            df_temporal = pd.read_csv(ruta_csv, encoding='utf-8-sig', low_memory=False)
        except Exception as e:
            df_temporal = pd.read_csv(ruta_csv, encoding='latin1', low_memory=False)

    
        df_temporal.columns = df_temporal.columns.str.lower()
        df_temporal = df_temporal.rename(columns={'ï»¿cobertura': 'cobertura'})

        # asegurar que cobertura sea texto
        if 'cobertura' in df_temporal.columns:
            df_temporal['cobertura'] = df_temporal['cobertura'].astype(str)

        columnas_muertos = ['condmuerto', 'pasamuerto', 'peatmuerto', 'ciclmuerto', 'otromuerto', 'nemuerto']
        columnas_heridos = ['condherido', 'pasaherido', 'peatherido', 'ciclherido', 'otroherido', 'neherido']

        for col in columnas_muertos + columnas_heridos:
            if col in df_temporal.columns:
                # errors='coerce' convierte el texto no numérico a NaN, y luego fillna(0) lo vuelve 0
                df_temporal[col] = pd.to_numeric(df_temporal[col], errors='coerce').fillna(0).astype(int)
            else:
                df_temporal[col] = 0
        
        # Crear columnas con total de heridos y fallecidos
        df_temporal['total_fallecidos'] = df_temporal[columnas_muertos].sum(axis=1)
        df_temporal['total_heridos'] = df_temporal[columnas_heridos].sum(axis=1)

        # Guardar por bloques
        nombre_parquet = nombre_archivo.replace('.csv', '.parquet')
        ruta_guardado = os.path.join(carpeta_salida_parquet, nombre_parquet)

        #Guardar aarchivo parquet
        df_temporal.to_parquet(ruta_guardado, index=False)
        
        # Liberamos la memoria RAM 
        del df_temporal 
        
    print(f"\nTodos los bloques se guardaron.")
    print(f"Los archivos para Ray en: {os.path.abspath(carpeta_salida_parquet)}\n")

if __name__ == "__main__":
    ruta_inegi = "C:/Users/Asus/OneDrive/Desktop/Nueva/Computo Paralelo y distribuido/Proyecto_Ray_Accidentes/conjunto_de_datos"
    carpeta_parquet_final = "datos_atus_parquet_bloques"
    
    limpiar_procesar_por_bloques(ruta_inegi, carpeta_parquet_final)

    
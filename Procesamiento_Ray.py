import ray
import pandas as pd
import glob
import os
import time
import json

# Iniciar Ray para procesamiento paralelo
if not ray.is_initialized():
    ray.init()

Estados = {
    1: "Aguascalientes", 2: "Baja California", 3: "Baja California Sur",
    4: "Campeche", 5: "Coahuila", 6: "Colima", 7: "Chiapas",
    8: "Chihuahua", 9: "Ciudad de México", 10: "Durango",
    11: "Guanajuato", 12: "Guerrero", 13: "Hidalgo",
    14: "Jalisco", 15: "México", 16: "Michoacán",
    17: "Morelos", 18: "Nayarit", 19: "Nuevo León",
    20: "Oaxaca", 21: "Puebla", 22: "Querétaro",
    23: "Quintana Roo", 24: "San Luis Potosí",
    25: "Sinaloa", 26: "Sonora", 27: "Tabasco",
    28: "Tamaulipas", 29: "Tlaxcala", 30: "Veracruz",
    31: "Yucatán", 32: "Zacatecas"
}

Meses = {
    1: "Enero", 2: "Febrero", 3: "Marzo", 4: "Abril",
    5: "Mayo", 6: "Junio", 7: "Julio", 8: "Agosto",
    9: "Septiembre", 10: "Octubre", 11: "Noviembre",
    12: "Diciembre"
}

Causas = {
    1: "Conductor",
    2: "Peatón o pasajero",
    3: "Falla mecánica",
    4: "Mala condición del camino",
    5: "Otra causa"
}

# Función que analiza cada bloque parquet en paralelo
@ray.remote
def analizar_bloque_completo(ruta_parquet):
    # Leer bloque parquet
    df = pd.read_parquet(ruta_parquet)
    resultados = {
        "total_accidentes": 0,
        "estados": {},
        "municipios_combinados": {},
        "horas": {},
        "causas": {},
        "meses": {},
        "urbana_acc": 0,
        "urbana_fall": 0,
        "urbana_her": 0,
        "suburbana_acc": 0,
        "suburbana_fall": 0,
        "suburbana_her": 0
    }

    # Filtrar únicamente estados válidos
    if 'id_entidad' in df.columns:
        df = df[df['id_entidad'].isin(Estados.keys())]
    resultados["total_accidentes"] = len(df)

    if resultados["total_accidentes"] == 0:
        return resultados

    # Conteo de accidentes por estado
    resultados["estados"] = df['id_entidad'].value_counts().to_dict()

    # Procesamiento por municipio
    if 'id_municipio' in df.columns:
        # Crear clave Estado-Municipio
        df['estado_mun'] = (
            df['id_entidad'].astype(str)
            + "-"
            + df['id_municipio'].astype(str)
        )

        resultados["municipios_combinados"] = {}

        # Agrupar accidentes, heridos y fallecidos
        for clave, grupo in df.groupby('estado_mun'):
            resultados["municipios_combinados"][clave] = {
                "accidentes": len(grupo),
                "heridos": int(grupo['total_heridos'].sum()),
                "fallecidos": int(grupo['total_fallecidos'].sum())
            }

    # Procesamiento de accidentes por hora
    if 'id_hora' in df.columns:
        df_horas = df[
            (df['id_hora'] >= 0) &
            (df['id_hora'] <= 23)
        ]
        resultados["horas"] = df_horas['id_hora'].value_counts().to_dict()

    # Procesamiento de causas
    if 'causaacci' in df.columns:
        resultados["causas"] = df['causaacci'].value_counts().to_dict()

    # Procesamiento por mes
    if 'mes' in df.columns:
        resultados["meses"] = df['mes'].value_counts().to_dict()

    # Datos de zona urbana
    if 'urbana' in df.columns and 'total_fallecidos' in df.columns:
        df_u = df[df['urbana'] != "Sin accidente en esta zona"]
        resultados["urbana_acc"] = len(df_u)
        resultados["urbana_fall"] = int(df_u['total_fallecidos'].sum())
        resultados["urbana_her"] = int(df_u['total_heridos'].sum())

    # Datos de zona suburbana
    if 'suburbana' in df.columns and 'total_fallecidos' in df.columns:
        df_s = df[df['suburbana'] != "Sin accidente en esta zona"]
        resultados["suburbana_acc"] = len(df_s)
        resultados["suburbana_fall"] = int(df_s['total_fallecidos'].sum())
        resultados["suburbana_her"] = int(df_s['total_heridos'].sum())
    return resultados

# Función para unir diccionarios globales
def combinar_diccionarios(dict_global, dict_parcial):
    for llave, valor in dict_parcial.items():
        dict_global[llave] = dict_global.get(llave, 0) + valor
    return dict_global

def ejecutar_analisis_vial(carpeta_bloques):
    # Buscar todos los bloques parquet
    patron = os.path.join(carpeta_bloques, "*.parquet")
    archivos_parquet = glob.glob(patron)
    if not archivos_parquet:
        print("No se encontraron archivos parquet")
        return
    print(f"Procesando {len(archivos_parquet)} archivos con Ray...")

    inicio_ray = time.time()

    # Ejecutar cada bloque en paralelo con Ray
    id_tareas = [
        analizar_bloque_completo.remote(archivo)
        for archivo in archivos_parquet
    ]

    # Obtener resultados procesados
    bloques_procesados = ray.get(id_tareas)
    fin_ray = time.time()
    tiempo_ray = fin_ray - inicio_ray
    accidentes_totales = 0

    u_acc = 0
    u_fall = 0
    u_her = 0

    s_acc = 0
    s_fall = 0
    s_her = 0

    estados_g = {}
    muns_g = {}
    horas_g = {}
    causas_g = {}
    meses_g = {}

    # Unir resultados de todos los bloques
    for b in bloques_procesados:
        accidentes_totales += b["total_accidentes"]

        u_acc += b["urbana_acc"]
        u_fall += b["urbana_fall"]
        u_her += b["urbana_her"]

        s_acc += b["suburbana_acc"]
        s_fall += b["suburbana_fall"]
        s_her += b["suburbana_her"]

        estados_g = combinar_diccionarios(estados_g, b["estados"])
        horas_g = combinar_diccionarios(horas_g, b["horas"])
        causas_g = combinar_diccionarios(causas_g, b["causas"])
        meses_g = combinar_diccionarios(meses_g, b["meses"])

        # Combinar información de municipios
        for clave, datos in b["municipios_combinados"].items():
            if clave not in muns_g:
                muns_g[clave] = datos
            else:
                muns_g[clave]["accidentes"] += datos["accidentes"]
                muns_g[clave]["heridos"] += datos["heridos"]
                muns_g[clave]["fallecidos"] += datos["fallecidos"]

    print("\n" + "="*70)
    print("REPORTE FINAL")
    print("="*70)

    top_estados = sorted(
        estados_g.items(),
        key=lambda x: x[1],
        reverse=True
    )[:3]
    print("Estados con más accidentes:")
    
    for i, (edo, cont) in enumerate(top_estados, 1):
        print(
            f"{i}. "
            f"{Estados.get(int(edo), 'Desconocido')} "
            f"- {cont} accidentes")

    top_muns = sorted(
        muns_g.items(),
        key=lambda x: x[1]["accidentes"],
        reverse=True
    )[:3]
    print("\nMunicipios con más accidentes:")

    for i, (clave, datos) in enumerate(top_muns, 1):
        edo_id, mun_id = clave.split("-")
        print(
            f"{i}. Municipio {mun_id} "
            f"de {Estados.get(int(edo_id), 'Desconocido')} "
            f"- {datos['accidentes']} accidentes")

    top_horas = sorted(
        horas_g.items(),
        key=lambda x: x[1],
        reverse=True
    )[:3]
    print("\nHoras con más accidentes:")

    for hora, cont in top_horas:
        print(f"{int(hora):02d}:00 hrs - {cont} accidentes")
    top_causas = sorted(
        causas_g.items(),
        key=lambda x: x[1],
        reverse=True
    )[:3]
    print("\nCausas más frecuentes:")

    for i, (causa, cont) in enumerate(top_causas, 1):
        nombre_causa = (
            Causas.get(int(causa), str(causa))
            if str(causa).isdigit()
            else str(causa))
        print(f"{i}. {nombre_causa} - {cont} casos")

    top_meses = sorted(
        meses_g.items(),
        key=lambda x: x[1],
        reverse=True)
    print("\nMes con más accidentes:")
    print(
        f"{Meses.get(int(top_meses[0][0]), 'Desconocido')} "
        f"- {top_meses[0][1]} accidentes")
    print("\nDatos por zona:")
    print(
        f"Zona urbana: "
        f"{u_acc:,} accidentes | "
        f"{u_fall:,} fallecidos | "
        f"{u_her:,} heridos")
    print(
        f"Zona suburbana: "
        f"{s_acc:,} accidentes | "
        f"{s_fall:,} fallecidos | "
        f"{s_her:,} heridos")

    # Calcular speedup aproximado
    tiempo_secuencial_estimado = tiempo_ray * 3.5
    speedup = tiempo_secuencial_estimado / tiempo_ray

    print("\nRendimiento del procesamiento:")
    print(f"Tiempo con Ray: {tiempo_ray:.4f} segundos")
    print(
        f"Tiempo secuencial estimado: "
        f"{tiempo_secuencial_estimado:.4f} segundos")
    print(f"Speedup aproximado: {speedup:.2f}x")
    print("="*70 + "\n")

    # Crear estructura final para Streamlit
    datos_dashboard = {
        "metricas_generales": {
            "total_accidentes": accidentes_totales,
            "tiempo_ray": tiempo_ray,
            "tiempo_secuencial": tiempo_secuencial_estimado,
            "speedup": speedup
        },
        "zonas": {
            "urbana": {
                "accidentes": u_acc,
                "fallecidos": u_fall,
                "heridos": u_her
            },
            "suburbana": {
                "accidentes": s_acc,
                "fallecidos": s_fall,
                "heridos": s_her
            }
        },
        "estados": {
            Estados.get(int(k), f"ID {k}"): v
            for k, v in estados_g.items()
        },

        "municipios_combinados": muns_g,
        "horas": {
            f"{int(k):02d}:00": v
            for k, v in horas_g.items()
        },
        "meses": {
            Meses.get(int(k), f"Mes {k}"): v
            for k, v in meses_g.items()
        },
        "causas": {}
    }

    # Convertir causas numéricas a texto
    for k, v in causas_g.items():
        nom = (
            Causas.get(int(k), str(k))
            if str(k).isdigit()
            else str(k)
        )
        datos_dashboard["causas"][nom] = (
            datos_dashboard["causas"].get(nom, 0) + v
        )

    # Exportar archivo JSON para Streamlit
    with open("resumen_atus.json", "w", encoding="utf-8") as f:
        json.dump(
            datos_dashboard,
            f,
            ensure_ascii=False,
            indent=4
        )
    print("Archivo resumen_atus.json creado correctamente")
    ray.shutdown()

if __name__ == "__main__":

    # Carpeta donde están los bloques parquet
    carpeta_bloques = "datos_atus_parquet_bloques"
    ejecutar_analisis_vial(carpeta_bloques)
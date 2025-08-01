# Descripcion del Proyecto

Este proyecto consiste en el diseño e implementación de un pipeline ETL (Extract, Transform, Load) completamente orquestado que centraliza datos de una plataforma de e-commerce, utilizando tecnologías modernas en la nube. El objetivo es transformar datos crudos provenientes de archivos JSON en S3, almacenarlos de forma optimizada en Amazon Redshift y habilitar su análisis posterior.

# Arquitectura Tecnológica

    Orquestación: Apache Airflow (Dockerizado)

    Transformación: AWS Glue (Spark en modo script y notebook)

    Almacenamiento crudo: Amazon S3

    Data Warehouse: Amazon Redshift Serverless

    Catálogo de datos: AWS Glue Data Catalog

    Lenguaje de transformación: PySpark

# Flujo del Proceso

<img src="images/transform-flow.png" alt="Pasos de transformación" width="500"/>

    Extracción de datos crudos
    Los datos de productos y compras se almacenan en formato JSON en un bucket de Amazon S3.

    Transformación con PySpark

    Se utiliza AWS Glue para:

        Estandarizar los formatos de fecha y precio

        Explotar listas anidadas de productos por compra

        Calcular relaciones entre compras y productos

        Calcular subtotales y totales por compra

        Filtrar y limpiar datos inválidos o inconsistentes

    Carga en Redshift Serverless
    Los datos transformados se cargan en tres tablas Redshift:

        processed_products

        processed_purchases

        purchase_relations

    Automatización con Airflow
    Se diseñó un DAG que orquesta el pipeline completo:
        Lanza los Glue Jobs de transformación y carga

# Script de creacion de tablas SQL

CREATE TABLE IF NOT EXISTS processed_products (
    product_id INT PRIMARY KEY,
    product_name VARCHAR(255),
    description VARCHAR(1000),
    price FLOAT, 
    category VARCHAR(255),
    created_at VARCHAR(20)
);

CREATE TABLE IF NOT EXISTS processed_purchases (
    purchase_id VARCHAR(255) PRIMARY KEY,
    status VARCHAR(50),
    credit_card_type VARCHAR(100),
    purchase_date VARCHAR(20) 
);

CREATE TABLE IF NOT EXISTS purchase_relations (
    purchase_id VARCHAR(255),
    product_id INT,
    quantity BIGINT,
    discount INT,
    PRIMARY KEY (purchase_id, product_id),
    FOREIGN KEY (purchase_id) REFERENCES purchases(purchase_id),
    FOREIGN KEY (product_id) REFERENCES products(product_id)
);


# Instrucciones de ejecucion

Antes de ejecutar el pipeline, asegúrate de tener configurado lo siguiente:

    Bucket S3 con las siguientes carpetas:

        s3://ecommerce-data-raw-dataengineer/scripts/ → contiene los scripts ETL (data_transformation_ecommerce.py, load_data_ecommerce.py)

        s3://ecommerce-data-raw-dataengineer/temp/ → usado como redshift_tmp_dir para carga a Redshift

    Glue Database y Tables (Catálogo de Glue):

        ecommerce_central_db con las siguientes tablas:

            processed_products

            processed_purchases

            purchase_relations

    Glue Job Settings:

        Nombre del Job de transformación: Data Transformation Ecommerce

        Nombre del Job de carga: Load Data Ecommerce

        Glue version: 3.0

        Worker Type: G.1X

        IAM Role: AWSGlueServiceRole-data-engineering

    Redshift Serverless configurado:

        Nombre de la base de datos: ecommerce

        Workgroup: default-workgroup

        Usuario: admin

        Conexión Glue configurada como: Redshift connection

    Conexión IAM correcta para Glue Jobs (con acceso a Redshift, Glue, S3)

    Airflow Docker levantado correctamente y DAG registrado.

# Estructura del DAG en Airflow

El DAG (ecommerce_etl) está compuesto por las siguientes tareas:

    extract_data → obtiene los datos desde la API (simulado en este caso o ya integrado).

    transform_data_with_glue → ejecuta el Glue Job que transforma los datos y los guarda como tablas en el catálogo de Glue.

    load_data_with_glue → ejecuta el Glue Job que carga las tablas transformadas desde el catálogo hacia Redshift.

# Ejecución Paso a Paso

    Levanta el entorno de Airflow:

docker-compose up -d

Accede a la interfaz de Airflow:
    Navega a http://localhost:8080
    Usuario y contraseña por defecto: airflow / airflow

Activa y ejecuta el DAG ecommerce_etl:
    Activa el toggle del DAG

Monitorea la ejecución:
    Revisa la consola de logs de cada tarea si ocurre algún error
    Espera a que el DAG finalice con el estado "Success"
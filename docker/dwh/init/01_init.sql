-- ==============================================================================
-- Inicialización de la capa DWH en PostgreSQL (Módulo 5075 - Big Data Aplicado)
-- Se ejecuta automáticamente al arrancar el contenedor postgres-dwh por 1ª vez.
-- ==============================================================================

CREATE TABLE IF NOT EXISTS ventas (
    id_venta SERIAL PRIMARY KEY,
    fecha DATE NOT NULL,
    tienda VARCHAR(50) NOT NULL,
    categoria VARCHAR(50) NOT NULL,
    producto VARCHAR(100) NOT NULL,
    unidades INTEGER NOT NULL CHECK (unidades > 0),
    precio_unitario NUMERIC(10, 2) NOT NULL CHECK (precio_unitario >= 0),
    importe NUMERIC(12, 2) NOT NULL CHECK (importe >= 0)
);

-- Carga inicial desde el fichero CSV montado en /docker-entrypoint-initdb.d/
COPY ventas (fecha, tienda, categoria, producto, unidades, precio_unitario, importe)
FROM '/docker-entrypoint-initdb.d/ventas.csv'
WITH (
    FORMAT csv,
    HEADER true,
    DELIMITER ',',
    ENCODING 'UTF8'
);

-- Índices recomendados para agilizar las consultas desde Power BI Desktop
CREATE INDEX IF NOT EXISTS idx_ventas_fecha ON ventas (fecha);
CREATE INDEX IF NOT EXISTS idx_ventas_categoria ON ventas (categoria);
CREATE INDEX IF NOT EXISTS idx_ventas_tienda ON ventas (tienda);

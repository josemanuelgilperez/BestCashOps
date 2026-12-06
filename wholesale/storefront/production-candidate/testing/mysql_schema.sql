-- Synthetic test tables. Never copy or read an operational database.
CREATE TABLE IF NOT EXISTS boxes (
 id INT AUTO_INCREMENT PRIMARY KEY,
 code VARCHAR(50) COLLATE utf8mb4_spanish2_ci NOT NULL UNIQUE,
 name VARCHAR(150) NOT NULL DEFAULT '', category VARCHAR(100) NOT NULL DEFAULT '',
 status VARCHAR(32) NOT NULL DEFAULT 'Disponible', units INT NOT NULL DEFAULT 0,
 precio_final DECIMAL(12,2), cost DECIMAL(12,2), pvp_total DECIMAL(12,2),
 base_price DECIMAL(12,2), weight DECIMAL(12,3), rate DECIMAL(8,2),
 discount DECIMAL(8,2) DEFAULT 0, margin_percent DECIMAL(8,2) DEFAULT 0,
 show_pallet BOOLEAN NOT NULL DEFAULT 1, finalized BOOLEAN NOT NULL DEFAULT 0,
 reservado_para VARCHAR(255), reservado_por VARCHAR(255),
 fecha_reserva DATE, fecha_venta DATE, devoluciones INT DEFAULT 0, overstock INT DEFAULT 0
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_spanish2_ci;
CREATE TABLE IF NOT EXISTS box_items (
 id INT AUTO_INCREMENT PRIMARY KEY, box_code VARCHAR(50) COLLATE utf8mb4_spanish2_ci NOT NULL,
 asin VARCHAR(20) NOT NULL, quantity INT NOT NULL DEFAULT 0,
 size VARCHAR(100) DEFAULT '', color VARCHAR(100) DEFAULT '',
 pvp_ud DECIMAL(12,2), precio_lote_ud DECIMAL(12,2), FOREIGN KEY(box_code) REFERENCES boxes(code) ON DELETE RESTRICT ON UPDATE RESTRICT, INDEX box_code_idx(box_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_spanish2_ci;
CREATE TABLE IF NOT EXISTS amazon_scraped_products (
 asin VARCHAR(20) PRIMARY KEY, precio VARCHAR(100), titulo_amazon TEXT, titulo_breve VARCHAR(50),
 descripcion_tecnica TEXT, precio_amazon DECIMAL(12,2), precio_coste DECIMAL(12,3)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_spanish2_ci;
CREATE TABLE IF NOT EXISTS amazon_delivery (
 ItemId VARCHAR(150) PRIMARY KEY, ShipmentRequestID VARCHAR(150),
 Asin VARCHAR(20), ItemDesc TEXT, Units INT, CurrencyCode VARCHAR(8) DEFAULT 'EUR',
 UnitRecovery DECIMAL(12,3), TotalRecovery DECIMAL(12,3), UnitCost DECIMAL(12,2),
 AmazonPrice DECIMAL(12,2), ItemPkgWeight DECIMAL(12,3), ItemPkgWeightUOM VARCHAR(20),
 RemovalReason VARCHAR(100), manifest_date DATE, manifest_country VARCHAR(8),
 source_file VARCHAR(255), LPN VARCHAR(100), FNSku VARCHAR(100),
 EAN VARCHAR(100), UPC VARCHAR(100), FCSku VARCHAR(100), BOL VARCHAR(150), PkgID VARCHAR(150)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_spanish2_ci;
CREATE TABLE IF NOT EXISTS box_envelope_data (
 code VARCHAR(50) PRIMARY KEY, packets INT, source VARCHAR(255), source_hash CHAR(64),
 actor VARCHAR(160), updated_at DATETIME, source_units INT, history LONGTEXT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_spanish2_ci;

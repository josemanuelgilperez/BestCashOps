CREATE TABLE storefront_claims (
 code VARCHAR(50) COLLATE utf8mb4_spanish2_ci PRIMARY KEY,
 namespace VARCHAR(64) NOT NULL,
 owner VARCHAR(100) NOT NULL,
 state ENUM('reserved','sold') NOT NULL,
 created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
 FOREIGN KEY(code) REFERENCES boxes(code) ON DELETE RESTRICT ON UPDATE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_spanish2_ci;
DELIMITER //
CREATE TRIGGER storefront_boxes_guard_v2 BEFORE UPDATE ON boxes FOR EACH ROW
BEGIN
 DECLARE expected VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_spanish2_ci;
 DECLARE claim_owner VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_spanish2_ci;
 SELECT IF(state='sold','Vendido','Reservado'),owner INTO expected,claim_owner FROM storefront_claims WHERE code=OLD.code FOR UPDATE;
 IF expected IS NOT NULL AND (NOT (NEW.status <=> expected) OR NOT (NEW.code <=> OLD.code) OR NOT (NEW.precio_final <=> OLD.precio_final) OR NOT (NEW.units <=> OLD.units) OR NOT (NEW.name <=> OLD.name) OR NOT (NEW.reservado_para <=> claim_owner) OR NOT (NEW.reservado_por <=> _utf8mb4'Tienda online' COLLATE utf8mb4_spanish2_ci) OR NOT (NEW.finalized <=> OLD.finalized)) THEN
  SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Pallet bloqueado por pedido web: gestionar desde pedidos';
 END IF;
END//
CREATE TRIGGER storefront_items_insert BEFORE INSERT ON box_items FOR EACH ROW
BEGIN
 DECLARE parent_id INT;
 DECLARE claim_owner VARCHAR(100);
 SELECT id INTO parent_id FROM boxes WHERE code=NEW.box_code FOR UPDATE;
 SELECT owner INTO claim_owner FROM storefront_claims WHERE code=NEW.box_code FOR UPDATE;
 IF claim_owner IS NOT NULL THEN
  SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Contenido bloqueado por pedido web';
 END IF;
END//
CREATE TRIGGER storefront_items_update BEFORE UPDATE ON box_items FOR EACH ROW
BEGIN
 DECLARE parent_id INT;
 DECLARE claim_owner VARCHAR(100);
 IF NOT (NEW.box_code <=> OLD.box_code) OR NOT (NEW.asin <=> OLD.asin) OR NOT (NEW.quantity <=> OLD.quantity) OR NOT (NEW.size <=> OLD.size) OR NOT (NEW.color <=> OLD.color) THEN
 SELECT id INTO parent_id FROM boxes WHERE code=LEAST(OLD.box_code,NEW.box_code) FOR UPDATE;
 SELECT id INTO parent_id FROM boxes WHERE code=GREATEST(OLD.box_code,NEW.box_code) FOR UPDATE;
 SELECT owner INTO claim_owner FROM storefront_claims WHERE code=OLD.box_code FOR UPDATE;
 IF claim_owner IS NULL THEN
  SELECT owner INTO claim_owner FROM storefront_claims WHERE code=NEW.box_code FOR UPDATE;
 END IF;
 IF claim_owner IS NOT NULL THEN
  SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Contenido bloqueado por pedido web';
 END IF;
 END IF;
END//
CREATE TRIGGER storefront_items_delete BEFORE DELETE ON box_items FOR EACH ROW
BEGIN
 DECLARE parent_id INT;
 DECLARE claim_owner VARCHAR(100);
 SELECT id INTO parent_id FROM boxes WHERE code=OLD.box_code FOR UPDATE;
 SELECT owner INTO claim_owner FROM storefront_claims WHERE code=OLD.box_code FOR UPDATE;
 IF claim_owner IS NOT NULL THEN
  SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Contenido bloqueado por pedido web';
 END IF;
END//
DELIMITER ;

DROP TRIGGER storefront_items_update;
DELIMITER //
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

DELIMITER ;

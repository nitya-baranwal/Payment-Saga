-- Database per service, enforced by grants: each service's user can only touch its own schema.
CREATE DATABASE IF NOT EXISTS orders;
CREATE DATABASE IF NOT EXISTS inventory;
CREATE DATABASE IF NOT EXISTS payments;

CREATE USER IF NOT EXISTS 'orders'@'%' IDENTIFIED BY 'orders';
CREATE USER IF NOT EXISTS 'inventory'@'%' IDENTIFIED BY 'inventory';
CREATE USER IF NOT EXISTS 'payments'@'%' IDENTIFIED BY 'payments';

GRANT ALL PRIVILEGES ON orders.* TO 'orders'@'%';
GRANT ALL PRIVILEGES ON inventory.* TO 'inventory'@'%';
GRANT ALL PRIVILEGES ON payments.* TO 'payments'@'%';
FLUSH PRIVILEGES;

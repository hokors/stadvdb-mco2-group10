-- Run once on EACH node (Node 1, 2 and 3) after the data is loaded.
-- Lets the app create new rides without picking an ID by hand.
--
-- New IDs start at 50,000,000 (above every sampled ride_id, max ~45.3M).
-- The app sets auto_increment_increment = 10 and a different auto_increment_offset (1..9)
-- for each (app node -> target node) path, so IDs created anywhere never collide.
ALTER TABLE rides MODIFY ride_id INT NOT NULL AUTO_INCREMENT;
ALTER TABLE rides AUTO_INCREMENT = 50000000;

-- Indexes for the search page (borough and date filters).
CREATE INDEX idx_rides_borough ON rides (pickup_borough);
CREATE INDEX idx_rides_datetime ON rides (pickup_datetime);

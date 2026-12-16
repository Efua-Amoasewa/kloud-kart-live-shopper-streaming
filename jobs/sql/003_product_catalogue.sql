-- 003_product_catalogue.sql -- which category each product belongs to.
--
-- Why it exists (data_findings F-06): about 0.5% of rows carry a category
-- written in an odd way ("fashion", "Groceries ", "phones & accessories"),
-- and most of those name a category that is not the product's own: a phone
-- charger labelled "fashion". Rows with the normal spelling always agree
-- with their product. So for a known product, the product decides the
-- category; the row's own text is used only for products not listed here.
--
-- Derived from the feed itself: in the rows with a normally spelt category,
-- every product id 9001-9026 appears under exactly one category, over a
-- thousand times each (evidence/diagnosis/product_categories.csv,
-- evidence/diagnosis/category_spelling_vs_product.txt).
-- When Kloud Kart's own product list is available it replaces this table.

CREATE TABLE IF NOT EXISTS live.product_catalogue (
    product_id    integer  PRIMARY KEY,
    category      text     NOT NULL,
    source        text     NOT NULL
);

INSERT INTO live.product_catalogue (product_id, category, source) VALUES
    (9001, 'Phones and Accessories', 'derived from the feed, 2026-12-16'),
    (9002, 'Phones and Accessories', 'derived from the feed, 2026-12-16'),
    (9003, 'Phones and Accessories', 'derived from the feed, 2026-12-16'),
    (9004, 'Phones and Accessories', 'derived from the feed, 2026-12-16'),
    (9005, 'Phones and Accessories', 'derived from the feed, 2026-12-16'),
    (9006, 'Phones and Accessories', 'derived from the feed, 2026-12-16'),
    (9007, 'Phones and Accessories', 'derived from the feed, 2026-12-16'),
    (9008, 'Phones and Accessories', 'derived from the feed, 2026-12-16'),
    (9009, 'Appliances',             'derived from the feed, 2026-12-16'),
    (9010, 'Appliances',             'derived from the feed, 2026-12-16'),
    (9011, 'Appliances',             'derived from the feed, 2026-12-16'),
    (9012, 'Appliances',             'derived from the feed, 2026-12-16'),
    (9013, 'Appliances',             'derived from the feed, 2026-12-16'),
    (9014, 'Appliances',             'derived from the feed, 2026-12-16'),
    (9015, 'Fashion',                'derived from the feed, 2026-12-16'),
    (9016, 'Fashion',                'derived from the feed, 2026-12-16'),
    (9017, 'Fashion',                'derived from the feed, 2026-12-16'),
    (9018, 'Fashion',                'derived from the feed, 2026-12-16'),
    (9019, 'Fashion',                'derived from the feed, 2026-12-16'),
    (9020, 'Fashion',                'derived from the feed, 2026-12-16'),
    (9021, 'Groceries',              'derived from the feed, 2026-12-16'),
    (9022, 'Groceries',              'derived from the feed, 2026-12-16'),
    (9023, 'Groceries',              'derived from the feed, 2026-12-16'),
    (9024, 'Groceries',              'derived from the feed, 2026-12-16'),
    (9025, 'Groceries',              'derived from the feed, 2026-12-16'),
    (9026, 'Groceries',              'derived from the feed, 2026-12-16')
ON CONFLICT (product_id) DO NOTHING;

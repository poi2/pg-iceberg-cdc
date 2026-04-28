CREATE TABLE orders (
    id SERIAL PRIMARY KEY,
    customer_name VARCHAR(100) NOT NULL,
    amount NUMERIC(10,2) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'pending',
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

INSERT INTO orders (customer_name, amount, status) VALUES
    ('Alice',   1500.00, 'pending'),
    ('Bob',     2300.50, 'shipped'),
    ('Charlie',  890.00, 'pending'),
    ('Diana',   4200.00, 'delivered'),
    ('Eve',     1100.75, 'pending');

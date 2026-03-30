CREATE DATABASE source_data;

\c source_data;

CREATE TABLE IF NOT EXISTS authors (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(255) NOT NULL,
    birth_year  INTEGER,
    nationality VARCHAR(100),
    genre       VARCHAR(100),
    awards      TEXT,
    bio         TEXT,
    created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS categories (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(100) NOT NULL UNIQUE,
    description TEXT,
    parent_id   INTEGER REFERENCES categories(id)
);

INSERT INTO authors (name, birth_year, nationality, genre, awards, bio) VALUES
('Agatha Christie',    1890, 'British',   'Mystery',        'Edgar Award',        'Reine du crime, auteure de 66 romans policiers.'),
('George Orwell',      1903, 'British',   'Dystopian',      'Prometheus Award',   'Auteur de 1984 et La Ferme des animaux.'),
('J.K. Rowling',       1965, 'British',   'Fantasy',        'British Book Award', 'Créatrice de la saga Harry Potter.'),
('Ernest Hemingway',   1899, 'American',  'Literary',       'Nobel Prize',        'Prix Nobel de littérature 1954.'),
('Virginia Woolf',     1882, 'British',   'Modernist',      'Femina Prize',       'Pionnière du roman de conscience.'),
('Franz Kafka',        1883, 'Czech',     'Existentialist', NULL,                 'Auteur de La Métamorphose et Le Procès.'),
('Toni Morrison',      1931, 'American',  'Literary',       'Nobel Prize',        'Prix Nobel de littérature 1993.'),
('Gabriel García Márquez', 1927, 'Colombian', 'Magic Realism', 'Nobel Prize',    'Père du réalisme magique latino-américain.'),
('Jane Austen',        1775, 'British',   'Romance',        NULL,                 'Auteure de Orgueil et Préjugés.'),
('Leo Tolstoy',        1828, 'Russian',   'Literary',       NULL,                 'Auteur de Guerre et Paix et Anna Karénine.');

INSERT INTO categories (name, description) VALUES
('Mystery',       'Romans policiers et thrillers'),
('Fantasy',       'Mondes imaginaires et magie'),
('Literary',      'Fiction littéraire et classiques'),
('Dystopian',     'Sociétés futuristes oppressives'),
('Romance',       'Romans sentimentaux'),
('Science Fiction','Anticipation et science'),
('Biography',     'Biographies et autobiographies'),
('History',       'Livres historiques'),
('Self Help',     'Développement personnel'),
('Children',      'Livres pour enfants');

-- La table lue par connecteurs/postgres.py. Exécuté une seule fois, au premier démarrage de la base.
CREATE TABLE mentions (
    id         SERIAL PRIMARY KEY,
    mot        TEXT NOT NULL,
    texte      TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),   -- rempli à l'insertion ; lors d'un UPDATE, il faut le changer soi-même
    deleted_at TIMESTAMPTZ                            -- soft delete : vide = ligne active, une date = ligne supprimée
);

CREATE INDEX ON mentions (updated_at);               -- le connecteur filtre et trie sur cette colonne

INSERT INTO mentions (mot, texte) VALUES
    ('kafka',   'Un article sur les consumer groups'),
    ('airflow', 'Une vidéo sur les DAGs'),
    ('python',  'Un billet sur les générateurs');

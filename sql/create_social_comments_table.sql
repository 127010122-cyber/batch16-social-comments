CREATE TABLE IF NOT EXISTS stg_social_comments (
    comment_id VARCHAR(255) PRIMARY KEY,
    source_platform VARCHAR(50),
    source_target_id VARCHAR(255),
    author_name VARCHAR(255),
    rating NUMERIC(3,1),
    comment_date TIMESTAMP,
    cleaned_text TEXT,
    char_count INTEGER,
    word_count INTEGER,
    keyword_flag BOOLEAN,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
-- ====================================================================================
-- CUSTOMER-360 DATA PIPELINE - COMPLETE SCHEMA WITH ENHANCEMENTS
-- ====================================================================================

-- Core Customer Data
CREATE TABLE customers (
    customer_id VARCHAR(50) PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    email VARCHAR(150) UNIQUE NOT NULL,
    phone VARCHAR(20),
    date_of_birth DATE,
    gender VARCHAR(10),
    registration_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    customer_status VARCHAR(20) DEFAULT 'active',
    preferred_language VARCHAR(10) DEFAULT 'en',
    marketing_opt_in BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE customer_preferences (
    preference_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    preference_category VARCHAR(50), -- communication, product, service
    preference_key VARCHAR(100),
    preference_value TEXT,
    data_source VARCHAR(50),
    confidence_level VARCHAR(20),
    last_updated DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Transaction/Order Data (Enhanced)
CREATE TABLE transactions (
    transaction_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    order_date TIMESTAMP NOT NULL,
    total_amount DECIMAL(10,2) NOT NULL,
    tax_amount DECIMAL(10,2),
    shipping_amount DECIMAL(10,2),
    discount_amount DECIMAL(10,2) DEFAULT 0,
    payment_method VARCHAR(50),
    transaction_status VARCHAR(20),
    channel VARCHAR(30), -- online, mobile, store
    store_location VARCHAR(100),
    coupon_code VARCHAR(30),
    currency VARCHAR(3) DEFAULT 'USD',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Transaction Items (Enhanced)
CREATE TABLE transaction_items (
    item_id VARCHAR(50) PRIMARY KEY,
    transaction_id VARCHAR(50) NOT NULL,
    product_id VARCHAR(50) NOT NULL,
    quantity INT NOT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    total_price DECIMAL(10,2) NOT NULL,
    discount_applied DECIMAL(10,2) DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 1. Product Catalog & Inventory (Enhanced)
CREATE TABLE products (
    product_id VARCHAR(50) PRIMARY KEY,
    product_name VARCHAR(200) NOT NULL,
    category VARCHAR(100) NOT NULL,
    subcategory VARCHAR(100),
    brand VARCHAR(100),
    price DECIMAL(10,2) NOT NULL,
    cost DECIMAL(10,2),
    launch_date DATE,
    status VARCHAR(20) DEFAULT 'active',
    supplier_id VARCHAR(50),
    weight_kg DECIMAL(8,2),
    dimensions VARCHAR(50),
    color VARCHAR(30),
    size VARCHAR(20),
    material VARCHAR(100),
    warranty_months INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Inventory Management (New)
CREATE TABLE inventory (
    inventory_id VARCHAR(50) PRIMARY KEY,
    product_id VARCHAR(50) NOT NULL,
    warehouse_location VARCHAR(100),
    quantity_available INT NOT NULL,
    quantity_reserved INT DEFAULT 0,
    reorder_level INT,
    last_restocked DATE,
    expiry_date DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE product_recommendations (
    recommendation_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    product_id VARCHAR(50) NOT NULL,
    recommendation_type VARCHAR(50), -- collaborative, content-based, hybrid
    confidence_score DECIMAL(3,2),
    recommendation_reason VARCHAR(200),
    generated_date TIMESTAMP,
    shown_date TIMESTAMP,
    clicked BOOLEAN DEFAULT FALSE,
    purchased BOOLEAN DEFAULT FALSE,
    model_version VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. Marketing Campaigns (Enhanced)
CREATE TABLE campaigns (
    campaign_id VARCHAR(50) PRIMARY KEY,
    campaign_name VARCHAR(200) NOT NULL,
    channel VARCHAR(50) NOT NULL,
    campaign_type VARCHAR(50), -- promotional, awareness, retention
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    budget DECIMAL(12,2),
    target_segment VARCHAR(100),
    campaign_objective VARCHAR(200),
    creative_version VARCHAR(50),
    a_b_test_group VARCHAR(10),
    created_by VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE customer_campaigns (
    interaction_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    campaign_id VARCHAR(50) NOT NULL,
    sent_date TIMESTAMP,
    opened_date TIMESTAMP,
    clicked_date TIMESTAMP,
    converted BOOLEAN DEFAULT FALSE,
    conversion_amount DECIMAL(10,2),
    bounce_reason VARCHAR(100),
    unsubscribed BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 3. Website/Digital Behavior (Enhanced)
CREATE TABLE web_sessions (
    session_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50),
    visit_date TIMESTAMP NOT NULL,
    pages_viewed INT DEFAULT 0,
    session_duration_minutes INT DEFAULT 0,
    device_type VARCHAR(30),
    browser VARCHAR(50),
    operating_system VARCHAR(50),
    screen_resolution VARCHAR(20),
    referrer_source VARCHAR(100),
    utm_campaign VARCHAR(100),
    utm_medium VARCHAR(50),
    utm_source VARCHAR(50),
    entry_page VARCHAR(200),
    exit_page VARCHAR(200),
    bounce BOOLEAN DEFAULT FALSE,
    ip_address VARCHAR(45),
    location_country VARCHAR(50),
    location_city VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE page_views (
    page_view_id VARCHAR(50) PRIMARY KEY,
    session_id VARCHAR(50) NOT NULL,
    page_url VARCHAR(500) NOT NULL,
    page_category VARCHAR(100),
    page_title VARCHAR(200),
    time_on_page_seconds INT DEFAULT 0,
    scroll_depth_percent INT DEFAULT 0,
    interactions_count INT DEFAULT 0,
    timestamp TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Digital Events Tracking (New)
CREATE TABLE digital_events (
    event_id VARCHAR(50) PRIMARY KEY,
    session_id VARCHAR(50) NOT NULL,
    customer_id VARCHAR(50),
    event_type VARCHAR(50) NOT NULL, -- click, scroll, form_submit, video_play
    event_category VARCHAR(50),
    event_action VARCHAR(100),
    element_id VARCHAR(100),
    element_class VARCHAR(100),
    event_value DECIMAL(10,2),
    timestamp TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 4. Social Media & Reviews (Enhanced)
CREATE TABLE customer_reviews (
    review_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    product_id VARCHAR(50) NOT NULL,
    rating INT CHECK (rating >= 1 AND rating <= 5),
    review_text TEXT,
    review_title VARCHAR(200),
    review_date DATE NOT NULL,
    verified_purchase BOOLEAN DEFAULT FALSE,
    helpful_votes INT DEFAULT 0,
    unhelpful_votes INT DEFAULT 0,
    moderation_status VARCHAR(20) DEFAULT 'pending',
    reviewer_age_range VARCHAR(20),
    reviewer_location VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE social_interactions (
    interaction_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    platform VARCHAR(30) NOT NULL,
    interaction_type VARCHAR(30) NOT NULL,
    content_type VARCHAR(50), -- post, story, reel, video
    content_id VARCHAR(100),
    sentiment_score DECIMAL(3,2) CHECK (sentiment_score >= -1 AND sentiment_score <= 1),
    engagement_level VARCHAR(20), -- low, medium, high
    reach_count INT DEFAULT 0,
    interaction_date TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Social Media Mentions (New)
CREATE TABLE social_mentions (
    mention_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50),
    platform VARCHAR(30) NOT NULL,
    mention_type VARCHAR(50), -- brand_mention, product_mention, complaint
    mention_text TEXT,
    sentiment_score DECIMAL(3,2),
    influence_score INT DEFAULT 0,
    follower_count INT DEFAULT 0,
    mention_date TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 5. Loyalty & Rewards (Enhanced)
CREATE TABLE loyalty_program (
    customer_id VARCHAR(50) PRIMARY KEY,
    program_tier VARCHAR(20) NOT NULL DEFAULT 'bronze',
    points_balance INT DEFAULT 0,
    points_earned_total INT DEFAULT 0,
    points_redeemed_total INT DEFAULT 0,
    points_expired_total INT DEFAULT 0,
    tier_start_date DATE NOT NULL,
    tier_expiry_date DATE,
    next_tier_threshold INT,
    lifetime_value DECIMAL(12,2) DEFAULT 0,
    enrollment_date DATE NOT NULL,
    last_activity_date DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE rewards_transactions (
    transaction_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    points_change INT NOT NULL,
    transaction_type VARCHAR(30) NOT NULL,
    transaction_reason VARCHAR(100),
    related_order_id VARCHAR(50),
    campaign_id VARCHAR(50),
    expiry_date DATE,
    transaction_date TIMESTAMP NOT NULL,
);

-- Loyalty Benefits (New)
CREATE TABLE loyalty_benefits (
    benefit_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    benefit_type VARCHAR(50) NOT NULL, -- discount, free_shipping, early_access
    benefit_value DECIMAL(10,2),
    benefit_description VARCHAR(200),
    valid_from DATE NOT NULL,
    valid_until DATE NOT NULL,
    usage_limit INT DEFAULT 1,
    times_used INT DEFAULT 0,
    status VARCHAR(20) DEFAULT 'active',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 6. Customer Service Extended (Enhanced)
CREATE TABLE service_agents (
    agent_id VARCHAR(50) PRIMARY KEY,
    agent_name VARCHAR(100) NOT NULL,
    department VARCHAR(50) NOT NULL,
    skill_level VARCHAR(20) NOT NULL,
    languages_spoken VARCHAR(100),
    hire_date DATE NOT NULL,
    status VARCHAR(20) DEFAULT 'active',
    performance_rating DECIMAL(3,2),
    total_cases_handled INT DEFAULT 0,
    average_resolution_time_hours DECIMAL(6,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE support_tickets (
    ticket_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    agent_id VARCHAR(50),
    ticket_type VARCHAR(50) NOT NULL, -- complaint, inquiry, technical, billing
    priority VARCHAR(10) NOT NULL DEFAULT 'medium',
    status VARCHAR(20) NOT NULL DEFAULT 'open',
    subject VARCHAR(200) NOT NULL,
    description TEXT,
    channel VARCHAR(30) NOT NULL, -- phone, email, chat, social
    created_date TIMESTAMP NOT NULL,
    first_response_date TIMESTAMP,
    resolved_date TIMESTAMP,
    satisfaction_rating INT,
    resolution_notes TEXT,
    escalated BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE call_logs (
    call_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    agent_id VARCHAR(50),
    call_type VARCHAR(20) NOT NULL,
    call_duration_minutes INT DEFAULT 0,
    wait_time_minutes INT DEFAULT 0,
    resolution_status VARCHAR(20),
    call_quality_score INT,
    call_date TIMESTAMP NOT NULL,
    phone_number VARCHAR(20),
    call_recording_url VARCHAR(500),
    transcript_summary TEXT,
    follow_up_required BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 7. Financial & Payment Data (Enhanced)
CREATE TABLE payment_methods (
    payment_method_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    payment_type VARCHAR(30) NOT NULL,
    provider VARCHAR(50), -- visa, mastercard, paypal, apple_pay
    card_last_four VARCHAR(4),
    expiry_month INT,
    expiry_year INT,
    is_default BOOLEAN DEFAULT FALSE,
    billing_address_id VARCHAR(50),
    security_score INT DEFAULT 0,
    fraud_flags INT DEFAULT 0,
    added_date DATE NOT NULL,
    last_used_date DATE,
    status VARCHAR(20) DEFAULT 'active',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE refunds_returns (
    return_id VARCHAR(50) PRIMARY KEY,
    original_transaction_id VARCHAR(50) NOT NULL,
    customer_id VARCHAR(50) NOT NULL,
    product_id VARCHAR(50),
    return_amount DECIMAL(10,2) NOT NULL,
    return_reason VARCHAR(100) NOT NULL,
    return_type VARCHAR(30), -- refund, exchange, store_credit
    return_date DATE NOT NULL,
    refund_processed_date DATE,
    return_status VARCHAR(20) NOT NULL,
    restocking_fee DECIMAL(10,2) DEFAULT 0,
    condition_assessment VARCHAR(50),
    agent_id VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Financial Risk Assessment (New)
CREATE TABLE risk_assessment (
    assessment_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    risk_score INT NOT NULL CHECK (risk_score >= 0 AND risk_score <= 100),
    risk_category VARCHAR(20) NOT NULL, -- low, medium, high, critical
    fraud_indicators JSON,
    payment_velocity_score INT,
    account_age_days INT,
    chargeback_count INT DEFAULT 0,
    assessment_date TIMESTAMP NOT NULL,
    model_version VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 8. Geographic & Shipping (Enhanced)
CREATE TABLE customer_addresses (
    address_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    address_type VARCHAR(20) NOT NULL,
    street_address VARCHAR(200) NOT NULL,
    apartment_unit VARCHAR(50),
    city VARCHAR(100) NOT NULL,
    state VARCHAR(50) NOT NULL,
    zip_code VARCHAR(20) NOT NULL,
    country VARCHAR(50) NOT NULL,
    latitude DECIMAL(10,8),
    longitude DECIMAL(11,8),
    is_primary BOOLEAN DEFAULT FALSE,
    address_validation_status VARCHAR(20),
    delivery_instructions TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE shipping_history (
    shipment_id VARCHAR(50) PRIMARY KEY,
    transaction_id VARCHAR(50) NOT NULL,
    customer_id VARCHAR(50) NOT NULL,
    shipping_address_id VARCHAR(50) NOT NULL,
    shipping_method VARCHAR(50) NOT NULL,
    carrier VARCHAR(50),
    tracking_number VARCHAR(100),
    estimated_delivery_date DATE,
    shipped_date DATE,
    in_transit_date DATE,
    out_for_delivery_date DATE,
    delivered_date DATE,
    shipping_cost DECIMAL(10,2),
    delivery_status VARCHAR(30) NOT NULL,
    delivery_attempts INT DEFAULT 0,
    delivery_signature VARCHAR(100),
    special_instructions TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""
Django settings for Zomato-Scraper project.
"""

import os
import sys
from pathlib import Path

# Build paths inside the project like this: BASE_DIR / 'subdir'.
BASE_DIR = Path(__file__).resolve().parent.parent
ROOT_DIR = BASE_DIR.parent

from config import load_env
env_file = ROOT_DIR / ".env" if (ROOT_DIR / ".env").exists() else BASE_DIR / ".env"
load_env(env_file)

# SECURITY WARNING: keep the secret key used in production secret!
SECRET_KEY = os.getenv('DJANGO_SECRET_KEY', 'django-insecure-zomato-scraper-redis-rq-postgres-key-2026')

# SECURITY WARNING: don't run with debug turned on in production!
DEBUG = True

def _split_csv_env(name: str) -> list[str]:
    return [item.strip() for item in os.getenv(name, '').split(',') if item.strip()]


# Application definition
INSTALLED_APPS = [
    'corsheaders',
    'rest_framework',
    'scraper_app',
    'django.contrib.admin',
    'django.contrib.auth',
    'django.contrib.contenttypes',
    'django.contrib.sessions',
    'django.contrib.messages',
    'django.contrib.staticfiles',
    'django_celery_beat',
]

MIDDLEWARE = [
    'corsheaders.middleware.CorsMiddleware',
    'django.middleware.security.SecurityMiddleware',
    'django.contrib.sessions.middleware.SessionMiddleware',
    'django.middleware.common.CommonMiddleware',
    'django.middleware.csrf.CsrfViewMiddleware',
    'django.contrib.auth.middleware.AuthenticationMiddleware',
    'django.contrib.messages.middleware.MessageMiddleware',
    'django.middleware.clickjacking.XFrameOptionsMiddleware',
]

CORS_ALLOWED_ORIGINS = [
    'http://localhost:5173',
    'http://127.0.0.1:5173',
    'http://192.168.0.10:5173',
    'http://localhost:8000',
    'http://127.0.0.1:8000',
    'http://192.168.0.10:8000',
    *_split_csv_env('EXTRA_CORS_ORIGINS'),
]

CORS_ALLOW_ALL_ORIGINS = False

CORS_ALLOW_CREDENTIALS = True

CSRF_TRUSTED_ORIGINS = [
    'http://localhost:5173',
    'http://127.0.0.1:5173',
    'http://192.168.0.10:5173',
    'http://localhost:8000',
    'http://127.0.0.1:8000',
    'http://192.168.0.10:8000',
    *_split_csv_env('EXTRA_CSRF_ORIGINS'),
]

ALLOWED_HOSTS = [
    'localhost',
    '127.0.0.1',
    '192.168.0.10',
    'backend',
    'testserver',
    *_split_csv_env('EXTRA_ALLOWED_HOSTS'),
]

WORKER_INTERNAL_SECRET = os.getenv('WORKER_INTERNAL_SECRET', '')

ROOT_URLCONF = 'zomato_scraper.urls'

# React Frontend Distribution Directory (Pure React SPA at root)
FRONTEND_DIST_DIR = ROOT_DIR / 'frontend' / 'dist'

TEMPLATES = [
    {
        'BACKEND': 'django.template.backends.django.DjangoTemplates',
        'DIRS': [FRONTEND_DIST_DIR],
        'APP_DIRS': True,
        'OPTIONS': {
            'context_processors': [
                'django.template.context_processors.request',
                'django.contrib.auth.context_processors.auth',
                'django.contrib.messages.context_processors.messages',
            ],
        },
    },
]

WSGI_APPLICATION = 'zomato_scraper.wsgi.application'

# PostgreSQL Database Configuration (Zero SQLite, Zero MongoDB)
POSTGRES_DB = os.getenv('POSTGRES_DB', 'zomato-scraper')
POSTGRES_USER = os.getenv('POSTGRES_USER', 'postgres')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD', '')
POSTGRES_HOST = os.getenv('POSTGRES_HOST', '127.0.0.1')
POSTGRES_PORT = int(os.getenv('POSTGRES_PORT', '5432'))
POSTGRES_SCHEMA = os.getenv('POSTGRES_SCHEMA', 'zomato')

DATABASES = {
    'default': {
        'ENGINE': 'django.db.backends.postgresql',
        'NAME': POSTGRES_DB,
        'USER': POSTGRES_USER,
        'PASSWORD': POSTGRES_PASSWORD,
        'HOST': POSTGRES_HOST,
        'PORT': POSTGRES_PORT,
        'OPTIONS': {
            'options': f'-c search_path={POSTGRES_SCHEMA},public',
        },
    }
}

# Single Redis Queue Configuration (Dedicated DB 1 for live; isolated DB 2 during test runs)
IS_TESTING = len(sys.argv) > 1 and sys.argv[1] == 'test'
REDIS_HOST = os.getenv('REDIS_HOST', '127.0.0.1')
REDIS_PORT = int(os.getenv('REDIS_PORT', '6379'))
REDIS_DB = int(os.getenv('TEST_REDIS_DB', '2')) if IS_TESTING else int(os.getenv('REDIS_DB', '1'))
REDIS_PASSWORD = os.getenv('REDIS_PASSWORD', None)
SINGLE_QUEUE_NAME = os.getenv('SINGLE_QUEUE_NAME', 'zomato')
ZOMATO_FAIR_PER_USER_WINDOW = int(os.getenv('ZOMATO_FAIR_PER_USER_WINDOW', '40'))
ZOMATO_FAIR_SINGLE_USER_WINDOW = int(os.getenv('ZOMATO_FAIR_SINGLE_USER_WINDOW', '40'))
ZOMATO_FAIR_MAX_GLOBAL_QUEUED = int(os.getenv('ZOMATO_FAIR_MAX_GLOBAL_QUEUED', '40'))

# Slack Alerts Configuration
SLACK_WEBHOOK_URL = os.getenv('SLACK_WEBHOOK_URL', '')
SLACK_BOT_TOKEN = os.getenv('SLACK_BOT_TOKEN', '')
SLACK_CHANNEL = os.getenv('SLACK_CHANNEL', '')
SLACK_ALERT_ENABLED = os.getenv('SLACK_ALERT_ENABLED', 'true').lower() in ('true', '1', 'yes')
SLACK_MIN_SUCCESS_RATE = float(os.getenv('SLACK_MIN_SUCCESS_RATE', '99.0'))

from urllib.parse import quote

# Separate Redis logical databases for Celery (isolated DBs 5/6 during test runs).
CELERY_REDIS_DB = int(os.getenv("TEST_CELERY_REDIS_DB", "5")) if IS_TESTING else int(os.getenv("CELERY_REDIS_DB", "3"))
CELERY_RESULT_REDIS_DB = int(os.getenv("TEST_CELERY_RESULT_REDIS_DB", "6")) if IS_TESTING else int(os.getenv("CELERY_RESULT_REDIS_DB", "4"))

redis_auth = (
    f":{quote(REDIS_PASSWORD, safe='')}@"
    if REDIS_PASSWORD
    else ""
)

redis_base = (
    f"redis://{redis_auth}"
    f"{REDIS_HOST}:{REDIS_PORT}"
)

if IS_TESTING:
    if CELERY_REDIS_DB in (1, 3, 4) or CELERY_RESULT_REDIS_DB in (1, 3, 4):
        raise RuntimeError("Refusing to run tests against live Redis DBs (1, 3, 4).")
    CELERY_BROKER_URL = os.getenv("TEST_CELERY_BROKER_URL", f"{redis_base}/{CELERY_REDIS_DB}")
    CELERY_RESULT_BACKEND = os.getenv("TEST_CELERY_RESULT_BACKEND", f"{redis_base}/{CELERY_RESULT_REDIS_DB}")
else:
    CELERY_BROKER_URL = os.getenv("CELERY_BROKER_URL", f"{redis_base}/{CELERY_REDIS_DB}")
    CELERY_RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", f"{redis_base}/{CELERY_RESULT_REDIS_DB}")

# Queue names
CELERY_TASK_DEFAULT_QUEUE = "zomato"

CELERY_RESTAURANT_QUEUE = "zomato"
CELERY_EXTRACTION_QUEUE = "zomato_extraction"
CELERY_SCHEDULER_QUEUE = "zomato_scheduler"
CELERY_FAILED_QUEUE = "zomato_failed"

# Route tasks to dedicated queues.
CELERY_TASK_ROUTES = {
    "scraper_app.tasks.extract_urls_task": {
        "queue": CELERY_EXTRACTION_QUEUE,
    },
    "scraper_app.tasks.process_restaurant_task": {
        "queue": CELERY_RESTAURANT_QUEUE,
    },
    "scraper_app.tasks.run_fair_feeder": {
        "queue": CELERY_SCHEDULER_QUEUE,
    },
    "scraper_app.tasks.recover_failed_restaurant_jobs": {
        "queue": CELERY_SCHEDULER_QUEUE,
    },
}

# Worker execution behavior
CELERY_TASK_TRACK_STARTED = True
CELERY_TASK_SEND_SENT_EVENT = True
CELERY_WORKER_SEND_TASK_EVENTS = True

CELERY_TASK_ACKS_LATE = True
CELERY_TASK_REJECT_ON_WORKER_LOST = True

# Avoid one worker reserving too many jobs ahead of time.
CELERY_WORKER_PREFETCH_MULTIPLIER = 1

CELERY_TASK_SERIALIZER = "json"
CELERY_RESULT_SERIALIZER = "json"
CELERY_ACCEPT_CONTENT = ["json"]

CELERY_RESULT_EXPIRES = 3600

# Redis broker visibility timeout & startup retry.
CELERY_BROKER_CONNECTION_RETRY_ON_STARTUP = True
CELERY_BROKER_TRANSPORT_OPTIONS = {
    "visibility_timeout": 7200,
}

# Max retries for failed Celery jobs
CELERY_TASK_MAX_RETRIES = int(os.getenv("CELERY_TASK_MAX_RETRIES", "3"))

# Use database-backed scheduler (keeps django_celery_beat PeriodicTasks & preserves Admin edits).
CELERY_BEAT_SCHEDULER = (
    "scraper_app.beat_scheduler:ZomatoDatabaseScheduler"
)

CELERY_BEAT_SCHEDULE = {
    "fair-feeder-every-1-minute": {
        "task": "scraper_app.tasks.run_fair_feeder",
        "schedule": float(os.getenv("CELERY_FAIR_FEEDER_INTERVAL", "60.0")),
        "options": {"queue": CELERY_SCHEDULER_QUEUE},
    },
    "recover-failed-jobs-every-5-minutes": {
        "task": "scraper_app.tasks.recover_failed_restaurant_jobs",
        "schedule": float(os.getenv("CELERY_FAILED_RECOVERY_INTERVAL", "300.0")),
        "options": {"queue": CELERY_SCHEDULER_QUEUE},
    },
}

# Password validation
AUTH_PASSWORD_VALIDATORS = [
    {
        'NAME': 'django.contrib.auth.password_validation.UserAttributeSimilarityValidator',
    },
    {
        'NAME': 'django.contrib.auth.password_validation.MinimumLengthValidator',
    },
    {
        'NAME': 'django.contrib.auth.password_validation.CommonPasswordValidator',
    },
    {
        'NAME': 'django.contrib.auth.password_validation.NumericPasswordValidator',
    },
]

# Internationalization
LANGUAGE_CODE = 'en-us'
TIME_ZONE = os.getenv('TIME_ZONE', 'Asia/Kolkata')
USE_I18N = True
USE_TZ = True

# Celery / Beat Timezone (IST / Asia/Kolkata)
CELERY_TIMEZONE = TIME_ZONE
CELERY_ENABLE_UTC = False

# Static files (CSS, JavaScript, Images)
STATIC_URL = '/static/'
STATICFILES_DIRS = [
    d for d in [FRONTEND_DIST_DIR / 'assets', BASE_DIR / 'static'] if d.exists()
]
STATIC_ROOT = BASE_DIR / 'staticfiles'

# Custom Test Runner for PostgreSQL schema
TEST_RUNNER = 'zomato_scraper.test_runner.PostgresSchemaTestRunner'

DEFAULT_AUTO_FIELD = 'django.db.models.BigAutoField'

# Google OAuth 2.0 Credentials
GOOGLE_CLIENT_ID = os.getenv('GOOGLE_CLIENT_ID', '')
GOOGLE_CLIENT_SECRET = os.getenv('GOOGLE_CLIENT_SECRET', '')
GOOGLE_PROJECT_ID = os.getenv('GOOGLE_PROJECT_ID', '')

# Session & Cookie Security for Cross-Origin / Single SPA / Google OAuth Popup
SESSION_COOKIE_AGE = 86400 * 30  # 30 days
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = 'Lax'
CSRF_COOKIE_HTTPONLY = False
CSRF_COOKIE_SAMESITE = 'Lax'
# Required for Google Identity Services (/gsi/transform) popup window.opener postMessage
SECURE_CROSS_ORIGIN_OPENER_POLICY = 'same-origin-allow-popups'

# Django REST Framework Configuration
REST_FRAMEWORK = {
    'DEFAULT_AUTHENTICATION_CLASSES': [
        'scraper_app.drf.authentication.ApiSessionAuthentication',
    ],
    'DEFAULT_PERMISSION_CLASSES': [
        'rest_framework.permissions.IsAuthenticated',
    ],
    'EXCEPTION_HANDLER': 'scraper_app.drf.exceptions.custom_exception_handler',
    'DEFAULT_RENDERER_CLASSES': [
        'rest_framework.renderers.JSONRenderer',
        'rest_framework.renderers.BrowsableAPIRenderer',
    ],
}


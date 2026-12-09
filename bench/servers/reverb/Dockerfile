# Laravel Reverb in a fresh Laravel app, set up the way Reverb's documentation recommends for
# production: the ext-uv event loop (the default stream_select loop cannot go past 1,024
# connections), OPcache with JIT, and no debug output. Credentials come from bench/compose.yaml.
FROM php:8.3-cli-alpine AS reverb

RUN apk add --no-cache libuv \
 && apk add --no-cache --virtual .build-deps $PHPIZE_DEPS libuv-dev linux-headers \
 && pecl install uv-beta \
 && docker-php-ext-install pcntl \
 && docker-php-ext-enable uv opcache \
 && apk del .build-deps \
 && rm -rf /tmp/pear

COPY --from=composer:2 /usr/bin/composer /usr/bin/composer
WORKDIR /app
RUN composer create-project laravel/laravel . --no-install --no-scripts --no-interaction \
 && composer require laravel/reverb:^1 --no-update --no-interaction \
 && composer update --no-dev --optimize-autoloader --no-interaction \
 && composer clear-cache

COPY php.ini /usr/local/etc/php/conf.d/zz-bench.ini
EXPOSE 8080
CMD ["php", "artisan", "reverb:start", "--host=0.0.0.0", "--port=8080", "--no-interaction"]

# Reverb scaled out, as its documentation describes for more than one server, on the CPUs of this
# one: a Reverb process per CPU, sharing port 8080, with Redis relaying events between them.
FROM reverb AS scaled

RUN apk add --no-cache redis
COPY reverb-scaled.php config/reverb.php
COPY --chmod=755 scaled.sh /usr/local/bin/reverb-scaled
CMD ["reverb-scaled"]

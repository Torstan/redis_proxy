# Filtered Redis 6.2 unit tests for redis_proxy.

test {ZRANGE BYSCORE REV LIMIT} {
        r zrange z1 5 0 BYSCORE REV LIMIT 0 2 WITHSCORES
    } {d 4 c 3}

test {ZRANGE BYLEX} {
        r zrange z1 \[b \[c BYLEX
    } {b c}

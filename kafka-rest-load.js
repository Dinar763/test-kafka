import http from 'k6/http';
import { check } from 'k6';
import { Trend, Counter, Rate } from 'k6/metrics';


const messageLatency = new Trend('k6_message_latency', true);
const messagesSent = new Counter('k6_messages_sent');
const messageErrors = new Rate('k6_message_errors');

export const options = {
    scenarios: {
        stage1: {
            executor: 'constant-arrival-rate',
            rate: 5,
            timeUnit: '1s',
            duration: '5m',
            preAllocatedVUs: 10,
            maxVUs: 20,
        },
        stage2: {
            executor: 'constant-arrival-rate',
            rate: 10,
            timeUnit: '1s',
            duration: '5m',
            startTime: '5m',
            preAllocatedVUs: 15,
            maxVUs: 50,
        },
    },
    thresholds: {
        http_req_failed: ['rate<0.05'],
        http_req_duration: ['p(95)<800'],
        'k6_message_errors': ['rate<0.01'],
    },
};

const KAFKA_REST_URL = 'http://localhost:8082/topics/input-topic';

export default function () {
    const startTime = Date.now();
    const userId = `user_${__VU}_${__ITER}`;

    const payload = JSON.stringify({
        records: [{
            key: String(userId),
            value: {
                userId: userId,
                timestamp: Date.now(),
                action: 'test_load',
                vu: __VU,
                iter: __ITER,
            },
        }],
    });

    const params = {
        headers: {
            'Content-Type': 'application/vnd.kafka.json.v2+json',
            'Accept': 'application/vnd.kafka.v2+json',
        },
    };

    const res = http.post(KAFKA_REST_URL, payload, params);

    const duration = Date.now() - startTime;
    messageLatency.add(duration);

    const success = check(res, {
        'status is 200': (r) => r.status === 200,
        'produced successfully': (r) => r.body.includes('offsets'),
    });

    if (success) {
        messagesSent.add(1);
        messageErrors.add(0);
    } else {
        messageErrors.add(1);
    }
}
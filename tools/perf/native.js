// Reference workload for the official k6 v2.4.0 binary.
import http from 'k6/http';

export const options = {
  userAgent: 'mini-k6',
  scenarios: {
    bench: {
      executor: 'shared-iterations',
      vus: Number(__ENV.VUS),
      iterations: Number(__ENV.ITERS),
      maxDuration: '10m',
    },
  },
};

export default function () {
  http.get(__ENV.TARGET_URL);
}

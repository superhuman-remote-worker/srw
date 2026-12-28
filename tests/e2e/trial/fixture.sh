fixture_dir=tests/e2e/app/deterministic_provider
trial_kubectl create configmap srw-trial-fixture --from-file=run.py=/dev/stdin < "$fixture_dir/run.py"
trial_kubectl create configmap srw-trial-model --from-file=provider.py=/dev/stdin < "$fixture_dir/provider.py"
img=$(trial_kubectl get deploy srw-orchestrator -o jsonpath='{.spec.template.spec.containers[0].image}')
trial_kubectl apply -f - <<YAML
apiVersion: apps/v1
kind: Deployment
metadata:
  name: srw-e2e-model-fixture
spec:
  replicas: 1
  selector:
    matchLabels: {app: srw-e2e-model-fixture}
  template:
    metadata:
      labels: {app: srw-e2e-model-fixture}
    spec:
      automountServiceAccountToken: false
      containers:
      - name: inference
        image: $img
        imagePullPolicy: IfNotPresent
        command: [python, /fixture/run.py]
        env:
        - name: PYTHONPATH
          value: /fixture
        - name: E2E_CONTROL_TOKEN
          value: trial-control
        - name: E2E_INFERENCE_API_KEY
          value: trial-fixture
        volumeMounts:
        - {name: scripts, mountPath: /fixture}
      volumes:
      - name: scripts
        projected:
          sources:
          - configMap: {name: srw-trial-fixture}
          - configMap: {name: srw-trial-model}
---
apiVersion: v1
kind: Service
metadata: {name: srw-e2e-model-fixture}
spec:
  selector: {app: srw-e2e-model-fixture}
  ports:
  - {port: 8000, targetPort: 8000}
YAML
trial_kubectl rollout status deployment/srw-e2e-model-fixture --timeout=90s
trial_kubectl exec -i deploy/srw-orchestrator -- sh -c 'cat >/tmp/model.yaml && python -m orchestrator.seed.llm_config --payload /tmp/model.yaml' <<'YAML'
systemEndpoints:
  - label: SRW deterministic E2E fixture
    baseUrl: http://srw-e2e-model-fixture:8000/v1
    apiKey: trial-fixture
    models:
      - id: e2e-chat
        displayName: E2E Chat
        family: e2e
        contextWindow: 128000
        capabilities: [chat, auxiliary]
defaults:
  chat: e2e-chat
  auxiliary: e2e-chat
YAML

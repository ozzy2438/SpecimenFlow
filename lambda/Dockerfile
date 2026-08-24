FROM public.ecr.aws/lambda/python:3.12

COPY src/specimenflow ${LAMBDA_TASK_ROOT}/specimenflow
COPY lambda/handler.py ${LAMBDA_TASK_ROOT}/handler.py

CMD ["handler.handler"]

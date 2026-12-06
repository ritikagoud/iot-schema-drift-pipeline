test:
	python -m unittest discover -s tests -v
demo:
	python -m iot_pipeline.main --count 1000
kafka-up:
	docker compose up -d
kafka-produce:
	python -m iot_pipeline.producer --count 2000 --rate 500
kafka-consume:
	python -m iot_pipeline.main --source kafka

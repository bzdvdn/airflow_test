#/bin/bash

dependencies_dirs="etl"
wheel_dir="/tmp/dist/wheels"

echo "Start build dependencies"

for dir in $dependencies_dirs
do
  cd $dir && poetry build -f wheel -o $wheel_dir
  cd -
done

echo "finish build dependencies"
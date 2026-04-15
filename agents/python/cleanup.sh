ssh -o StrictHostKeyChecking=no hadoop-worker1 'pkill -u hadoop yes; pkill -u hadoop dd 2>/dev/null; true'
/usr/local/hadoop/bin/yarn application -list | grep application_ | awk '{print $1}' | xargs -r /usr/local/hadoop/bin/yarn application -kill
python3 /home/hadoop/anode_agent.py reset
hdfs dfs -rm -r /user/hadoop/out_wordcount /user/hadoop/out_terasort 2>/dev/null

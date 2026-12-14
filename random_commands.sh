### single batch example
bash trexs-pipeline/run_batch_local.sh --smdc \
    -f /home/jimartin/trexs/trexs-pipeline/pid01055-1/targets_pid01055_sca02_batch0001.txt \
    --catalog /home/jimartin/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
    --data-dir /home/jimartin/romcom \
    -p 1055 \
    -d 2 \
    -b F146 \
    --execution-plan 1 \
    -j 12 \
    --cutout-workers 16 \
    --do-dia \
    --use-dumo \
    --package


### for loop SMDC batch processing
for i in $(seq 7 20); do
    batch=$(printf "batch%04d" "$i")
    target_file="/home/jimartin/trexs/trexs-pipeline/pid01055-1/targets_pid01055_sca02_${batch}.txt"
    echo "=== Running ${batch} ==="
    bash trexs-pipeline/run_batch_local.sh --smdc \
        -f "$target_file" \
        --catalog /home/jimartin/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
        --data-dir /home/jimartin/romcom \
        -p 1055 \
        -d 2 \
        -b F146 \
        --execution-plan 1 \
        -j 16 \
        --cutout-workers 12 \
        --do-dia \
        --package \
        --use-dumo
done


## xargs version
seq 1 20 | xargs -I {} printf "/home/jimartin/trexs/trexs-pipeline/pid01055-1/targets_pid01055_sca02_batch%04d.txt\n" {} \
| xargs -P 1 -I {} bash trexs-pipeline/run_batch_local.sh --smdc \
    -f {} \
    --catalog /home/jimartin/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
    --data-dir /home/jimartin/romcom \
    -p 1055 \
    -d 2 \
    -b F146 \
    --execution-plan 1 \
    -j 34 \
    --cutout-workers 34 \
    --do-dia \
    --package


### allocate a computing node
salloc --nodes=1 --ntasks=1 --cpus-per-task=12 --time=4:00:00 --partition=cpu-lg --mem=16GB --job-name=batch-lc-run --no-shell


# job array version
sbatch trexs-pipeline/run_pipeline_slurm_array.sh \
    --catalog /home/jimartin/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
    --data-dir /home/jimartin/romcom \
    -p 1055 \
    -d 2 \
    -b F146 \
    --execution-plan 1 \
    --do-dia \
    --package \
    --use-dumo

# single job
sbatch trexs-pipeline/run_pipeline_slurm.sh /home/jimartin/trexs/trexs-pipeline/pid01055-1/targets_pid01055_sca02_batch0001.txt


### conda pack env
conda-pack -p "$CONDA_PREFIX" --ignore-editable-packages -o env_config/conda_env_roman-trexs-uv.tar.gz


## sumary tables
python trexs-pipeline/process_lightcurve_summary.py \
    --smdc \
    --pid 1055 \
    --sca 2 \
    --archives-dir /data/jimartin/romcom/pid01055/archives \
    --output-dir /data/jimartin/romcom/pid01055/summaries \
    --workers 6



### for loop local batch processing
for i in $(seq 2 251); do
    batch=$(printf "batch%04d" "$i")
    target_file="/Users/jimartin/Work/ROMAN/TRExS/repos/trexs-pipeline/batches/targets_pid01055_sca02_${batch}.txt"
    echo "=== Running ${batch} ==="
    bash trexs-pipeline/run_batch_local.sh \
        -f "$target_file" \
        --catalog /Users/jimartin/Work/ROMAN/data/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
        -p 1055 \
        -d 2 \
        -b F146 \
        --execution-plan 1 \
        -j 10 \
        --cutout-workers 16 \
        --do-dia \
        --package \
        --use-dumo
done


## local batch LC extraction 
bash trexs-pipeline/run_batch_local.sh \
    -f /Users/jimartin/Work/ROMAN/TRExS/repos/trexs-pipeline/batches/targets_pid01055_sca02_batch0001.txt \
    -j 10 \
    --cutout-workers 16 \
    -p 1055 \
    -d 2 \
    -b F146 \
    --catalog /Users/jimartin/Work/ROMAN/data/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
    --epsf crds \
    --use-dumo \
    --do-dia \
    --package


## extract single light curve example
roman-lc-extract \
    --ra 250.37959630297246 \
    --dec 48339218839561 \
    --pid 1055 \
    --filter F146 \
    --detector 2 \
    --cutout-size 25 \
    --catalog /Users/jimartin/Work/ROMAN/data/romcom/pid01055/catalogs/MATCHUP.MASTER.XYM \
    --output-dir /Users/jimartin/Work/ROMAN/data/romcom/pid01055/lightcurves/sca02 \
    --do-dia --use-dumo --epsf crds\
    --plot --max-files 50



## creating ePSF library
# Local workstation
bash trexs-pipeline/build_epsf_library.sh --local -p 1055 -b F146 -j 6

# SMDC compute node
bash trexs-pipeline/build_epsf_library.sh --smdc -p 1055 -b F146 -j 6
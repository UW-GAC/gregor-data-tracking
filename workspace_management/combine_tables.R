library(AnVIL)
library(dplyr)
library(readr)
library(lubridate)

conversion_function <- function(cm) {
  if (is.character(cm)) {
    return(as.character)
  } else if (is.logical(cm)) {
    return(as.logical)
  } else if (is.integer(cm)) {
    return(as.integer)
  } else if (is.numeric(cm)) {
    return(as.numeric)
  } else if (is.Date(cm)) {
    return(ymd)
  } else if (is.timepoint(cm)) {
    return(ymd_hms)
  } else {
    return(as.character)
  }
}

combine_tables <- function(table_name, model, workspaces, namespace) {
  print(paste("table", table_name))
  lapply(workspaces, function(x) {
    print(paste("workspace", x))
    tables <- avtables(namespace=namespace, name=x)
    if (table_name %in% tables$table) {
      table <- avtable(table_name, namespace=namespace, name=x)
      # map columns to expected data types so they can be combined
      if (!grepl("_set$", t)) {
        for (c in names(table)) {
          #print(paste("column", c))
          FUN <- conversion_function(model[[table_name]][[c]])
          table[[c]] <- FUN(table[[c]])
        }
      }
      return(table)
    } else {
      #warning("table ", table_name, " not present in workspace ", x)
      return(NULL)
    }
  }) %>% bind_rows() %>%
    distinct() # check for duplicate rows
}


# create experiment table
experiment_table <- function(table_list) {
  experiment_tables <- names(table_list)[grepl("^experiment", names(table_list))]
  experiment_tables <- experiment_tables[!grepl("_set$", experiment_tables)]
  lapply(experiment_tables, function(t) {
    if ("rna_sample_type" %in% names(table_list[[t]])) {
      table_list[[t]] <- table_list[[t]] %>%
        filter((!rna_sample_type %in% "isogenic_cell_line"))
    }
    if ("proteomics_sample_type" %in% names(table_list[[t]])) {
      table_list[[t]] <- table_list[[t]] %>%
        filter((proteomics_sample_type %in% "GREGoR_sample"))
    }
    table_list[[t]] %>%
      select(id_in_table = paste0(t, "_id"), analyte_id) %>%
      left_join(table_list[["analyte"]]) %>%
      select(id_in_table, participant_id) %>%
      mutate(experiment_id = paste(t, id_in_table, sep="."),
             table_name = t)
  }) %>% bind_rows()
}


# create aligned table
aligned_table <- function(table_list) {
  # select only one aligned table for optical mapping
  drop_opt_map <- c("aligned_assembly_optical_mapping", "aligned_optical_mapping")
  aligned_tables <- setdiff(
    names(table_list)[grepl("^aligned", names(table_list))],
    c(
      names(table_list)[grepl("_set$", names(table_list))],
      drop_opt_map
    )
  )
  lapply(aligned_tables, function(t) {
    if (grepl("optical_mapping", t)) {
      experiment_table <- "experiment_optical_mapping"
      experiment_id <- paste0(experiment_table, "_id")
      tmp <- table_list[[t]] %>%
        left_join(table_list[["molecule_file_optical_mapping"]], 
                  by="molecule_file_optical_mapping_id") %>%
        select(id_in_table = paste0(t, "_id"), !!experiment_id,
               aligned_file = paste0(t, "_file"),
               aligned_index_file = paste0(t, "_index_file")) %>%
        left_join(table_list[[experiment_table]]) %>%
        select(id_in_table, !!experiment_id, analyte_id,
               aligned_file, aligned_index_file) %>%
        left_join(table_list[["analyte"]]) %>%
        select(id_in_table, participant_id, 
               aligned_file, aligned_index_file) %>%
        mutate(aligned_id = paste(t, id_in_table, sep="."),
               table_name = t)
    } else {
      experiment_table <- sub("^aligned", "experiment", t)
      experiment_id <- paste0(experiment_table, "_id")
      table_list[[t]] %>%
        select(id_in_table = paste0(t, "_id"), !!experiment_id,
               aligned_file = paste0(t, "_file"),
               aligned_index_file = paste0(t, "_index_file")) %>%
        left_join(table_list[[experiment_table]]) %>%
        select(id_in_table, !!experiment_id, analyte_id,
               aligned_file, aligned_index_file) %>%
        filter(!is.na(analyte_id)) %>% # remove isogenic cell lines and other controls
        left_join(table_list[["analyte"]]) %>%
        select(id_in_table, participant_id, 
               aligned_file, aligned_index_file) %>%
        mutate(aligned_id = paste(t, id_in_table, sep="."),
               table_name = t)
    }
  }) %>% bind_rows()
}


# create isogenic_cell_line table
isogenic_cell_line <- function(table_list) {
  experiment_tables <- intersect(names(table_list), c("experiment_rna_short_read", "experment_atac_short_read"))
  if (length(experiment_tables) == 0) return(NULL)
  lapply(experiment_tables, function(t) {
    if ("rna_sample_type" %in% names(table_list[[t]])) {
      table_list[[t]] <- table_list[[t]] %>%
        filter((rna_sample_type %in% "isogenic_cell_line"))
    }
    table_list[[t]] %>%
      select(id_in_table = paste0(t, "_id")) %>%
      mutate(isogenic_cell_line_id = paste(t, id_in_table, sep="."),
             table_name = t)
  }) %>% bind_rows()
}


# write tables to tsv
write_to_bucket <- function(table_list, bucket) {
  file_list <- list()
  for (t in names(table_list)) {
    tmpfile <- tempfile()
    write_tsv(table_list[[t]], tmpfile)
    outfile <- paste0(bucket, "/data_tables/", t, ".tsv")
    avcopy(tmpfile, outfile)
    unlink(tmpfile)
    file_list[[t]] <- outfile
  }
  return(file_list)
}

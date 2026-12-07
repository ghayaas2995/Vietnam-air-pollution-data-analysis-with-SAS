* Sample of the first CSV (rows 495-544 of HoChiMinhCity_PM2.5_2016_12_MTD.csv) read inline instead of PROC IMPORT*;
data HCMC_2016_12;
  infile datalines dsd truncover;
  length Site $16 Parameter $16 Date__LT_ $19 AQI_Category 8 Conc__Unit $5 Duration $4 QC_Name $5;
  input Site $ Parameter $ Date__LT_ $ Year Month Day Hour AQI AQI_Category _24_hr__Midpoint_Avg__Conc_ Raw_Conc_ Conc__Unit $ Duration $ QC_Name $;
datalines;
Ho Chi Minh City,PM2.5 - Principal,2016-12-21 02:00 PM,2016,12,21,14,116,3,41.4,54.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-21 03:00 PM,2016,12,21,15,117,3,42.0,35.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-21 04:00 PM,2016,12,21,16,119,3,43.0,44.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-21 05:00 PM,2016,12,21,17,122,3,44.2,38.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-21 06:00 PM,2016,12,21,18,125,3,45.1,35.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-21 07:00 PM,2016,12,21,19,130,3,47.2,24.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-21 08:00 PM,2016,12,21,20,137,3,50.3,27.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-21 09:00 PM,2016,12,21,21,142,3,52.0,28.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-21 10:00 PM,2016,12,21,22,145,3,53.2,32.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-21 11:00 PM,2016,12,21,23,148,3,54.4,28.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 12:00 AM,2016,12,22,00,148,3,54.7,38.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 01:00 AM,2016,12,22,01,148,3,54.5,52.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 02:00 AM,2016,12,22,02,145,3,53.3,63.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 03:00 AM,2016,12,22,03,140,3,51.5,63.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 04:00 AM,2016,12,22,04,138,3,50.5,73.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 05:00 AM,2016,12,22,05,135,3,49.3,78.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 06:00 AM,2016,12,22,06,133,3,48.6,94.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 07:00 AM,2016,12,22,07,131,3,47.8,128.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 08:00 AM,2016,12,22,08,131,3,47.7,123.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 09:00 AM,2016,12,22,09,131,3,47.8,89.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 10:00 AM,2016,12,22,10,133,3,48.5,985.0,UG/M3,1 Hr,Invalid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 11:00 AM,2016,12,22,11,133,3,48.5,35.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 12:00 PM,2016,12,22,12,134,3,48.8,24.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 01:00 PM,2016,12,22,13,133,3,48.5,21.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 02:00 PM,2016,12,22,14,131,3,47.6,13.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 03:00 PM,2016,12,22,15,127,3,46.0,12.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 04:00 PM,2016,12,22,16,123,3,44.4,17.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 05:00 PM,2016,12,22,17,119,3,42.7,21.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 06:00 PM,2016,12,22,18,115,3,41.2,18.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 07:00 PM,2016,12,22,19,109,3,38.8,21.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 08:00 PM,2016,12,22,20,103,3,36.4,29.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 09:00 PM,2016,12,22,21,100,2,35.4,44.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 10:00 PM,2016,12,22,22,97,2,34.2,33.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-22 11:00 PM,2016,12,22,23,99,2,35.0,34.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 12:00 AM,2016,12,23,00,100,2,35.2,31.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 01:00 AM,2016,12,23,01,103,3,36.2,31.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 02:00 AM,2016,12,23,02,106,3,37.6,28.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 03:00 AM,2016,12,23,03,110,3,39.3,25.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 04:00 AM,2016,12,23,04,114,3,40.8,35.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 05:00 AM,2016,12,23,05,116,3,41.5,43.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 06:00 AM,2016,12,23,06,117,3,42.1,38.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 07:00 AM,2016,12,23,07,118,3,42.5,74.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 08:00 AM,2016,12,23,08,119,3,42.8,100.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 09:00 AM,2016,12,23,09,120,3,43.1,61.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 10:00 AM,2016,12,23,10,119,3,42.8,53.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 11:00 AM,2016,12,23,11,120,3,43.1,40.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 12:00 PM,2016,12,23,12,120,3,43.3,47.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 01:00 PM,2016,12,23,13,121,3,43.7,56.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 02:00 PM,2016,12,23,14,122,3,44.2,54.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-23 03:00 PM,2016,12,23,15,128,3,46.6,48.0,UG/M3,1 Hr,Valid
;
run;

* CLEANING 2016 MONTH DATASET*;
********************************************************************************************************************************;

* lets first explore contents and means of this dataset*;

proc contents data=HCMC_2016_12;
run;

* Exploring all the numeric variables with proc means procedure*;

PROC MEANS DATA=HCMC_2016_12 n nmiss mean median min max skewness kurtosis std mode range;
VAR _numeric_;
RUN;

* Exploring Character variables*;

proc freq data=HCMC_2016_12 order=freq ;
table _char_ ;
run;

* Issues:-
2 values in raw conc = 985 and those 2 values 'Inval' in QC_name variable.
Convert AQI category variable from numerical to categorical
delete 24 hour mid point conc column and add now cast conc column*;

* deleting 985 raw conc values*;

data hcmc_2016_12;
set hcmc_2016_12;
if raw_conc_ >900 then  raw_conc_=.;
if qc_name = 'Inval' then qc_name = '';
run;

* back filling values for raw_conc and treating qc_name*;
* sorting to make sure the values are in order*;

proc sort data=hcmc_2016_12;
by date__lt_;
run;

DATA hcmc_2016_12;
	SET hcmc_2016_12;
	RETAIN _Raw_Conc_;

	IF NOT MISSING(Raw_Conc_) THEN
		_Raw_Conc_=Raw_Conc_;
	ELSE
		Raw_Conc_=_Raw_Conc_;
	DROP _Raw_Conc_;
	RETAIN _YEAR;
	
	if qc_name ='' then qc_name ='Valid';
	run;
********************************************************************************************************************************;
	
* Deleting 24 hour mid point conc column and calculate now cast conc column*;

data hcmc_2016_12;
set hcmc_2016_12 (Drop= _24_hr__Midpoint_Avg__Conc_);
run;

data hcmc_2016_12;
	array conc{0:11} _temporary_;
	set hcmc_2016_12 ;
	by Date__LT_;
	conc{11}=conc{10};
	conc{10}=conc{9};
	conc{9}=conc{8};
	conc{8}=conc{7};
	conc{7}=conc{6};
	conc{6}=conc{5};
	conc{5}=conc{4};
	conc{4}=conc{3};
	conc{3}=conc{2};
	conc{2}=conc{1};
	conc{1}=conc{0};
	conc{0}=Raw_conc_;
	c_min=min(of conc{*});
	c_max=max(of conc{*});
	weight_factor=c_min/c_max;

	if weight_factor<0.5 then
		weight_factor=0.5;
	sum_product=0;
	weight_sum=0;

	do i=0 to 11;

		if conc{i}='.' then
			continue;
		sum_product=sum_product+conc{i}*(weight_factor**(i));
		weight_sum=weight_sum+(weight_factor**(i));
	end;
	NowCast_Conc_=sum_product/weight_sum;
	NowCast_Conc_=Round(NowCast_Conc_, 0.1);
	drop c_max c_min i weight_factor weight_sum sum_product;

run;
	
* Re calculating AQI values*;

DATA hcmc_2016_12;
	SET hcmc_2016_12;
	if (NowCast_Conc_>=0 and NowCast_Conc_<12.1) then
		AQI=round(((NowCast_Conc_-0)/(12))*(50-0)+0);

	if (NowCast_Conc_>=12.1 and NowCast_Conc_<35.5) then
		AQI=round(((NowCast_Conc_-12.1)/(35.4-12.1))*(100-51)+51);

	if (NowCast_Conc_>=35.5 and NowCast_Conc_<55.5) then
		AQI=round(((NowCast_Conc_-35.5)/(55.4-35.5))*(150-101)+101);

	if (NowCast_Conc_>=55.5 and NowCast_Conc_<150.5) then
		AQI=round(((NowCast_Conc_-55.5)/(150.4-55.5))*(200-151)+151);

	if (NowCast_Conc_>=150.5 and NowCast_Conc_<250.5) then
		AQI=round(((NowCast_Conc_-150.5)/(250.4-150.5))*(300-201)+201);

	if (NowCast_Conc_>=250.5 and NowCast_Conc_<350.5) then
		AQI=round(((NowCast_Conc_-250.5)/(350.4-250.5))*(400-301)+301);

	if (NowCast_Conc_>=350.5 and NowCast_Conc_<500.5) then
		AQI=round(((NowCast_Conc_-350.5)/(500.4-350.5))*(500-401)+0);
run;		
		
/* creating a new column Aqi_Category_Corrected*/;

DATA hcmc_2016_12;
	SET hcmc_2016_12;

	LENGTH AQI_Category_Corrected $30.;

	IF AQI_CATEGORY=1 THEN
		AQI_CATEGORY_CORRECTED='Good';

	IF AQI_CATEGORY=2 THEN
		AQI_CATEGORY_CORRECTED='Moderate';

	IF AQI_CATEGORY=3 THEN
		AQI_CATEGORY_CORRECTED='Unhealthy for Sensitive Groups';

	IF AQI_CATEGORY=4 THEN
		AQI_CATEGORY_CORRECTED='Unhealthy';

	IF AQI_CATEGORY=5 THEN
		AQI_CATEGORY_CORRECTED='Very Unhealthy';

	IF AQI_CATEGORY=6 THEN
		AQI_CATEGORY_CORRECTED='Hazarodus';
RUN;

/* Now removing old 'AQI_Category' column and renaming 'AQI_Category_Corrected' to 'AQI_Category'*/
DATA hcmc_2016_12 (DROP=AQI_Category);
	SET hcmc_2016_12;
RUN;

DATA hcmc_2016_12 (RENAME=(AQI_Category_Corrected=AQI_Category));
	SET hcmc_2016_12;

run;

********************************************************************************************************************************;
